using Confluent.Kafka;
using KafkaHighThroughput.Consumer.Abstractions;
using Microsoft.Extensions.Logging;
using System.Runtime.ExceptionServices;
using KafkaHighThroughput.Diagnostics;

namespace KafkaHighThroughput.Consumer.Internal;

/// <summary>
/// Retries handler failures with capped exponential backoff and jitter, then invokes
/// dead-letter handling and applies the configured poison behavior. Caller cancellation
/// is propagated without retry or dead-letter routing.
/// </summary>
internal sealed class ExponentialBackoffRetryPolicy<TKey, TValue> : IRetryPolicy<TKey, TValue>
{
    /// <summary>
    /// Maximum delay for one retry interval.
    /// </summary>
    public static readonly TimeSpan MaxBackoffDelay = TimeSpan.FromMinutes(5);

    private readonly int _maxAttempts;
    private readonly TimeSpan _initialDelay;
    private readonly IDeadLetterHandler<TKey, TValue> _deadLetterHandler;
    private readonly IConsumerMetrics _metrics;
    private readonly ILogger _logger;
    private readonly PoisonMessageBehavior _poisonMessageBehavior;
    private readonly TimeSpan? _handlerTimeout;
    private static readonly Random Jitter = Random.Shared;

    public ExponentialBackoffRetryPolicy(
        int maxAttempts,
        TimeSpan initialDelay,
        IDeadLetterHandler<TKey, TValue> deadLetterHandler,
        IConsumerMetrics metrics,
        ILogger logger,
        PoisonMessageBehavior poisonMessageBehavior = PoisonMessageBehavior.StopConsumer,
        TimeSpan? handlerTimeout = null)
    {
        if (!Enum.IsDefined(poisonMessageBehavior))
            throw new ArgumentOutOfRangeException(nameof(poisonMessageBehavior), "An explicit supported poison-message behavior is required.");
        if (maxAttempts < 1)
            throw new ArgumentOutOfRangeException(nameof(maxAttempts), maxAttempts,
                "Must be at least 1 - with 0, the attempt loop would never execute, leaving no exception " +
                "to report and nothing ever actually attempted.");
        if (initialDelay < TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(initialDelay), initialDelay, "Must not be negative.");
        if (handlerTimeout is { } timeout && timeout <= TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(handlerTimeout), handlerTimeout, "Must be positive when configured.");

        _maxAttempts = maxAttempts;
        _initialDelay = initialDelay;
        _deadLetterHandler = deadLetterHandler;
        _metrics = metrics;
        _logger = logger;
        _poisonMessageBehavior = poisonMessageBehavior;
        _handlerTimeout = handlerTimeout;
    }

    public async Task ExecuteAsync(
        ConsumeResult<TKey, TValue> message,
        Func<ConsumeResult<TKey, TValue>, CancellationToken, Task> handler,
        CancellationToken cancellationToken)
    {
        using var activity = KafkaDiagnostics.ActivitySource.StartActivity("kafka.consume.handle");
        activity?.SetTag("messaging.system", "kafka");
        activity?.SetTag("messaging.operation", "process");
        activity?.SetTag("messaging.destination.name", message.Topic);
        activity?.SetTag("messaging.kafka.partition", message.Partition.Value);
        activity?.SetTag("messaging.kafka.offset", message.Offset.Value);

        Exception? lastException = null;

        for (int attempt = 1; attempt <= _maxAttempts; attempt++)
        {
            try
            {
                await InvokeHandlerAsync(message, handler, cancellationToken);
                _metrics.RecordProcessed();
                return;
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                // Shutdown cancellation is not a processing failure.
                throw;
            }
            catch (Exception ex) when (attempt < _maxAttempts)
            {
                lastException = ex;
                _metrics.RecordRetry(message.Topic);

                // Cap exponential growth before converting it into a delay.
                var uncappedDelay = _initialDelay * Math.Pow(2, attempt - 1);
                var delay = uncappedDelay > MaxBackoffDelay ? MaxBackoffDelay : uncappedDelay;
                var jitterMs = Jitter.Next(0, 50);

                _logger.LogWarning(
                    KafkaLogEvents.HandlerRetry,
                    ex,
                    "Processing failed (attempt {Attempt}/{MaxAttempts}) for {Topic}/{Partition}@{Offset}, retrying in {DelayMs}ms",
                    attempt, _maxAttempts, message.Topic, message.Partition.Value, message.Offset.Value, delay.TotalMilliseconds + jitterMs);

                await Task.Delay(delay + TimeSpan.FromMilliseconds(jitterMs), cancellationToken);
            }
            catch (Exception ex)
            {
                lastException = ex;
            }
        }

        _metrics.RecordProcessingFailed();
        _metrics.RecordDeadLetter(message.Topic);
        activity?.SetStatus(System.Diagnostics.ActivityStatusCode.Error, lastException?.Message);
        _logger.LogError(KafkaLogEvents.DeadLetter, lastException,
            "Processing permanently failed for {Topic}/{Partition}@{Offset} after {MaxAttempts} attempts; routing to dead-letter handler",
            message.Topic, message.Partition.Value, message.Offset.Value, _maxAttempts);

        await _deadLetterHandler.HandleAsync(message, lastException!, cancellationToken);

        if (_poisonMessageBehavior == PoisonMessageBehavior.StopConsumer)
            ExceptionDispatchInfo.Capture(lastException!).Throw();
    }

    private async Task InvokeHandlerAsync(
        ConsumeResult<TKey, TValue> message,
        Func<ConsumeResult<TKey, TValue>, CancellationToken, Task> handler,
        CancellationToken cancellationToken)
    {
        if (_handlerTimeout is null)
        {
            await handler(message, cancellationToken);
            return;
        }

        using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeoutCts.CancelAfter(_handlerTimeout.Value);

        try
        {
            // Cancellation is cooperative. Await the handler itself so a handler that
            // ignores cancellation cannot overlap with a retry or outlive its DI scope.
            await handler(message, timeoutCts.Token);
        }
        catch (OperationCanceledException exception)
            when (!cancellationToken.IsCancellationRequested && timeoutCts.IsCancellationRequested)
        {
            throw new TimeoutException(
                $"Kafka handler exceeded the configured timeout of {_handlerTimeout.Value}.",
                exception);
        }
    }
}

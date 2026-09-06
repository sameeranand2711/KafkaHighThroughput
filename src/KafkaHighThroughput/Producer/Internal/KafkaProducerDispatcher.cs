using System.Threading.Channels;
using System.Runtime.ExceptionServices;
using Confluent.Kafka;
using KafkaHighThroughput.Producer.Abstractions;
using KafkaHighThroughput.Producer.Configuration;
using KafkaHighThroughput.Diagnostics;
using KafkaHighThroughput.Hosting.Health;
using KafkaHighThroughput.Serialization;
using KafkaHighThroughput.Serialization.Internal;
using Microsoft.Extensions.Logging;

namespace KafkaHighThroughput.Producer.Internal;

/// <summary>
/// Moves messages from a bounded application channel to native producer handles and
/// owns polling, fault propagation, and shutdown.
/// </summary>
internal sealed class KafkaProducerDispatcher<TKey, TValue> : IKafkaProducer<TKey, TValue>
{
    private readonly Channel<Envelope> _channel;
    private readonly IProducerHandlePool<TKey, TValue> _pool;
    private readonly IProducerMetrics _metrics;
    private readonly ILogger _logger;
    private readonly Task _pumpTask;
    private readonly CancellationTokenSource _cts = new();
    private readonly CancellationTokenSource _directOperationCts = new();
    private readonly AsyncDeliveryFailureDispatcher<TKey, TValue> _failureDispatcher;
    private readonly KafkaProducerHealthState? _healthState;
    private readonly string _producerName;
    private readonly TimeSpan _pumpDrainTimeout;
    private readonly object _disposeSync = new();
    private readonly TaskCompletionSource _poolOperationsDrained =
        new(TaskCreationOptions.RunContinuationsAsynchronously);
    private Task? _disposeTask;
    private int _lifecycleState;
    private int _activePoolOperations;

    // First terminal fault from either the pump or a native callback. Access only
    // through Interlocked because both paths can race.
    private Exception? _fault;

    public KafkaProducerDispatcher(
        KafkaProducerSettings settings,
        IProducerMetrics metrics,
        ILoggerFactory loggerFactory,
        string producerName = "default",
        IProducerDeliveryFailureSink<TKey, TValue>? deliveryFailureSink = null,
        KafkaProducerHealthState? healthState = null,
        IKafkaSerializer<TKey>? keySerializer = null,
        IKafkaSerializer<TValue>? valueSerializer = null,
        Func<Action<DeliveryReport<TKey, TValue>>, Action<Error>, IProducerHandlePool<TKey, TValue>>? poolFactory = null,
        TimeSpan? pumpDrainTimeout = null)
    {
        _metrics = metrics;
        _logger = loggerFactory.CreateLogger("KafkaHighThroughput.Producer.Dispatcher");
        _producerName = producerName;
        _healthState = healthState;
        _pumpDrainTimeout = pumpDrainTimeout ?? TimeSpan.FromSeconds(30);
        _failureDispatcher = new AsyncDeliveryFailureDispatcher<TKey, TValue>(deliveryFailureSink, _logger);

        // Construct before the pool because its fatal-error callback can call
        // SetFault. Sharding selects handles; this channel still has one reader.
        _channel = Channel.CreateBounded<Envelope>(new BoundedChannelOptions(settings.ChannelCapacity)
        {
            SingleReader = true,
            SingleWriter = false,
            FullMode = BoundedChannelFullMode.Wait,
        });

        var deliveryHandler = new DeliveryReportHandler<TKey, TValue>(metrics, _logger, _failureDispatcher);
        Action<Error> onFatalError = e => SetFault(
                new KafkaException(e),
                $"Fatal producer error reported by librdkafka: {e.Reason}");
        _pool = poolFactory is null
            ? new ProducerHandlePool<TKey, TValue>(
                settings,
                deliveryHandler.Handle,
                loggerFactory,
                onFatalError,
                keySerializer: keySerializer is null ? null : new KafkaSerializerAdapter<TKey>(keySerializer),
                valueSerializer: valueSerializer is null ? null : new KafkaSerializerAdapter<TValue>(valueSerializer))
            : poolFactory(deliveryHandler.Handle, onFatalError);

        _pumpTask = Task.Run(() => PumpAsync(_cts.Token));
    }

    public ValueTask ProduceAsync(string topic, TKey? key, TValue value, CancellationToken cancellationToken = default)
    {
        if (Volatile.Read(ref _lifecycleState) != 0)
            return ValueTask.FromException(new ObjectDisposedException(nameof(KafkaProducerDispatcher<TKey, TValue>)));

        // A faulted pump cannot drain the channel, so reject writes immediately.
        var fault = Interlocked.CompareExchange(ref _fault, null, null);
        if (fault is not null)
            return ValueTask.FromException(new InvalidOperationException(
                "This producer has faulted and can no longer accept messages. See the inner exception for the original failure.",
                fault));

        var activity = KafkaDiagnostics.ActivitySource.StartActivity("kafka.produce.enqueue");
        if (activity is null)
            return _channel.Writer.WriteAsync(new Envelope(topic, key, value), cancellationToken);

        activity.SetTag("messaging.system", "kafka");
        activity.SetTag("messaging.operation", "publish");
        activity.SetTag("messaging.destination.name", topic);
        activity.SetTag("kafka.producer.name", _producerName);
        return WriteWithActivityAsync(new Envelope(topic, key, value), activity, cancellationToken);
    }

    private async ValueTask WriteWithActivityAsync(
        Envelope envelope,
        System.Diagnostics.Activity activity,
        CancellationToken cancellationToken)
    {
        using (activity)
        {
            try
            {
                await _channel.Writer.WriteAsync(envelope, cancellationToken);
            }
            catch (Exception exception)
            {
                activity.SetStatus(System.Diagnostics.ActivityStatusCode.Error, exception.Message);
                throw;
            }
        }
    }

    public async Task<DeliveryResult<TKey, TValue>> ProduceAndWaitForDeliveryAsync(
        string topic, TKey? key, TValue value, CancellationToken cancellationToken = default)
    {
        EnterPoolOperation();
        try
        {
            return await ProduceAndWaitForDeliveryCoreAsync(topic, key, value, cancellationToken);
        }
        finally
        {
            ExitPoolOperation();
        }
    }

    private async Task<DeliveryResult<TKey, TValue>> ProduceAndWaitForDeliveryCoreAsync(
        string topic, TKey? key, TValue value, CancellationToken cancellationToken)
    {
        var fault = Interlocked.CompareExchange(ref _fault, null, null);
        if (fault is not null)
            throw new InvalidOperationException(
                "This producer has faulted and can no longer accept messages. See the inner exception for the original failure.",
                fault);

        // Bypass the batching channel for per-message delivery confirmation. The
        // shared pump continues polling the rented handle to service its callback.
        using var activity = KafkaDiagnostics.ActivitySource.StartActivity("kafka.produce.delivery");
        activity?.SetTag("messaging.system", "kafka");
        activity?.SetTag("messaging.operation", "publish");
        activity?.SetTag("messaging.destination.name", topic);
        activity?.SetTag("kafka.producer.name", _producerName);

        var producer = _pool.Rent(key);
        var message = new Message<TKey, TValue> { Key = key!, Value = value };
        _metrics.RecordProduced();

        DeliveryResult<TKey, TValue> result;
        try
        {
            using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(
                cancellationToken,
                _directOperationCts.Token);
            result = await producer.ProduceAsync(topic, message, linkedCts.Token);
        }
        catch (ProduceException<TKey, TValue> ex)
        {
            _metrics.RecordFailed();
            activity?.SetStatus(System.Diagnostics.ActivityStatusCode.Error, ex.Error.Reason);
            _logger.LogWarning(KafkaLogEvents.ProducerDeliveryFailed, ex, "Delivery-aware produce failed for topic {Topic}: {Reason}", topic, ex.Error.Reason);
            throw;
        }

        // ProduceAsync normally throws for delivery failure; also require an explicit
        // persisted status before reporting success.
        if (result.Status != PersistenceStatus.Persisted)
        {
            var syntheticError = new Error(
                ErrorCode.Local_Fail,
                $"Produce completed without an exception but with persistence status '{result.Status}', not 'Persisted'.");

            _metrics.RecordFailed();
            activity?.SetStatus(System.Diagnostics.ActivityStatusCode.Error, syntheticError.Reason);
            _logger.LogWarning(
                KafkaLogEvents.ProducerDeliveryFailed,
                "Delivery-aware produce completed without an exception but was not confirmed persisted for topic {Topic}: {Reason} (status={Status})",
                topic, syntheticError.Reason, result.Status);
            throw new ProduceException<TKey, TValue>(syntheticError, result);
        }

        _metrics.RecordDelivered();
        return result;
    }

    private async Task PumpAsync(CancellationToken cancellationToken)
    {
        var reader = _channel.Reader;

        // Poll while idle so delivery callbacks do not depend on new channel traffic.
        const int idlePollIntervalMs = 100;

        try
        {
            while (!cancellationToken.IsCancellationRequested)
            {
                using var readCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
                readCts.CancelAfter(idlePollIntervalMs);

                bool hasData;
                try
                {
                    hasData = await reader.WaitToReadAsync(readCts.Token);
                }
                catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
                {
                    // Idle timer elapsed; service callbacks and continue waiting.
                    PollAllHandles();
                    continue;
                }

                if (!hasData) break; // channel completed

                while (reader.TryRead(out var envelope))
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    var producer = _pool.Rent(envelope.Key);
                    await ProduceEnvelopeAsync(producer, envelope, cancellationToken);
                }
            }
        }
        catch (OperationCanceledException)
        {
            // Normal shutdown.
        }
        catch (Exception ex)
        {
            // Complete the channel and make future producers fail fast.
            SetFault(ex, "Producer pump loop terminated unexpectedly");
        }
    }

    private async Task ProduceEnvelopeAsync(
        IProducer<TKey, TValue> producer,
        Envelope envelope,
        CancellationToken cancellationToken)
    {
        var message = new Message<TKey, TValue> { Key = envelope.Key!, Value = envelope.Value };

        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();

            try
            {
                producer.Produce(
                    envelope.Topic,
                    message,
                    _pool.OnDeliveryReport);

                // Count the message once librdkafka has accepted it. Queue-full
                // retries are attempts to enqueue the same envelope, not new
                // produced messages.
                _metrics.RecordProduced();
                producer.Poll(TimeSpan.Zero);
                return;
            }
            catch (KafkaException ex) when (ex.Error.Code == ErrorCode.Local_QueueFull)
            {
                // Retain this envelope and its selected shard. Stopping the channel
                // drain lets its bounded capacity propagate broker/native-queue
                // saturation back to application callers instead of faulting the
                // dispatcher or dropping/reordering the current envelope.
                producer.Poll(TimeSpan.Zero);
                await Task.Delay(TimeSpan.FromMilliseconds(1), cancellationToken);
            }
        }
    }

    /// <summary>
    /// Records the first terminal fault and rejects subsequent work.
    /// </summary>
    private void SetFault(Exception ex, string message)
    {
        // Preserve the original cause.
        if (Interlocked.CompareExchange(ref _fault, ex, null) is not null)
            return;

        _healthState?.MarkFatal(ex);
        _logger.LogCritical(KafkaLogEvents.ProducerFatal, ex, "{Message}; producer is now faulted and will reject further messages.", message);
        _channel.Writer.TryComplete(ex);
    }

    private void PollAllHandles()
    {
        foreach (var producer in _pool.All)
        {
            try
            {
                producer.Poll(TimeSpan.Zero);
            }
            catch (KafkaException ex)
            {
                _logger.LogWarning(ex, "Idle Poll() failed for a producer handle.");
            }
        }
    }

    public void Flush(TimeSpan timeout)
    {
        EnterPoolOperation();
        try
        {
            FlushCore(timeout);
        }
        finally
        {
            ExitPoolOperation();
        }
    }

    private void FlushCore(TimeSpan timeout)
    {
        var remaining = timeout;
        foreach (var producer in _pool.All)
        {
            var sw = System.Diagnostics.Stopwatch.StartNew();
            producer.Flush(remaining);
            remaining -= sw.Elapsed;
            if (remaining < TimeSpan.Zero) remaining = TimeSpan.Zero;
        }
    }

    public ProducerMetricsSnapshot GetMetrics() => _metrics.Snapshot();

    public ValueTask DisposeAsync()
    {
        lock (_disposeSync)
        {
            // Start outside this monitor so synchronous cancellation callbacks
            // cannot re-enter DisposeAsync before _disposeTask has been assigned.
            _disposeTask ??= Task.Run(DisposeCoreAsync);
            return new ValueTask(_disposeTask);
        }
    }

    private async Task DisposeCoreAsync()
    {
        Interlocked.CompareExchange(ref _lifecycleState, 1, 0);
        _channel.Writer.TryComplete();

        Exception? firstException = null;

        try
        {
            _directOperationCts.Cancel();
        }
        catch (Exception ex)
        {
            firstException = ex;
        }

        if (Volatile.Read(ref _activePoolOperations) == 0)
            _poolOperationsDrained.TrySetResult();

        try
        {
            await _pumpTask.WaitAsync(_pumpDrainTimeout);
        }
        catch (TimeoutException)
        {
            _cts.Cancel();
            _logger.LogWarning(KafkaLogEvents.ProducerStopping, "Pump loop did not drain within timeout; cancelling.");

            // Cancellation is cooperative. Do not touch the native producer pool
            // until the pump has actually observed it and exited.
            try
            {
                await _pumpTask;
            }
            catch (Exception ex)
            {
                firstException ??= ex;
            }
        }
        catch (Exception ex)
        {
            firstException ??= ex;
        }

        try
        {
            await _poolOperationsDrained.Task;
        }
        catch (Exception ex)
        {
            firstException ??= ex;
        }

        try
        {
            FlushCore(TimeSpan.FromSeconds(10));
        }
        catch (Exception ex)
        {
            firstException ??= ex;
        }

        try
        {
            await _failureDispatcher.DisposeAsync();
        }
        catch (Exception ex)
        {
            firstException ??= ex;
        }

        try
        {
            _pool.Dispose();
        }
        catch (Exception ex)
        {
            firstException ??= ex;
        }
        finally
        {
            _directOperationCts.Dispose();
            _cts.Dispose();
            Volatile.Write(ref _lifecycleState, 2);
        }

        if (firstException is not null)
            ExceptionDispatchInfo.Capture(firstException).Throw();
    }

    private void EnterPoolOperation()
    {
        if (Volatile.Read(ref _lifecycleState) != 0)
            throw new ObjectDisposedException(nameof(KafkaProducerDispatcher<TKey, TValue>));

        Interlocked.Increment(ref _activePoolOperations);

        // Close the race where disposal begins between the first state check and
        // incrementing the operation count. Disposal will now wait for this method
        // to release its lease before disposing the native handles.
        if (Volatile.Read(ref _lifecycleState) == 0)
            return;

        ExitPoolOperation();
        throw new ObjectDisposedException(nameof(KafkaProducerDispatcher<TKey, TValue>));
    }

    private void ExitPoolOperation()
    {
        if (Interlocked.Decrement(ref _activePoolOperations) == 0 &&
            Volatile.Read(ref _lifecycleState) != 0)
        {
            _poolOperationsDrained.TrySetResult();
        }
    }

    private readonly record struct Envelope(string Topic, TKey? Key, TValue Value);
}

using KafkaHighThroughput.Consumer.Abstractions;
using KafkaHighThroughput.Consumer.Internal;
using KafkaHighThroughput.Hosting.Abstractions;
using Microsoft.Extensions.Logging;
using KafkaHighThroughput.Hosting.Health;
using KafkaHighThroughput.Serialization;

namespace KafkaHighThroughput.Hosting.Internal;

/// <summary>
/// Builds a complete consumer pipeline from configuration resolved at runtime. Each
/// hosted worker calls the singleton factory once during startup.
/// </summary>
internal sealed class KafkaConsumerWorkerFactory
{
    private readonly ILoggerFactory _loggerFactory;
    private readonly IConsumerLagRegistrationSink? _lagMonitor;

    public KafkaConsumerWorkerFactory(
        ILoggerFactory loggerFactory,
        IEnumerable<IConsumerLagRegistrationSink> lagMonitors)
    {
        _loggerFactory = loggerFactory;
        _lagMonitor = lagMonitors.SingleOrDefault();
    }

    public KafkaBatchConsumerHost<TKey, TValue> Create<TKey, TValue>(
        KafkaConsumerWorkerConfiguration configuration,
        string consumerName = "default",
        IDeadLetterHandler<TKey, TValue>? deadLetterHandler = null,
        KafkaConsumerHealthState? healthState = null,
        IKafkaDeserializer<TKey>? keyDeserializer = null,
        IKafkaDeserializer<TValue>? valueDeserializer = null)
    {
        var settings = configuration.Settings;
        var metrics = new DiagnosticsConsumerMetrics(consumerName: consumerName);

        if (configuration.PoisonMessageBehavior == PoisonMessageBehavior.ContinueAfterDeadLetter &&
            deadLetterHandler is null)
        {
            throw new InvalidOperationException(
                $"Consumer '{consumerName}' uses ContinueAfterDeadLetter but no " +
                $"{nameof(IDeadLetterHandler<TKey, TValue>)} is registered.");
        }

        var effectiveDeadLetterHandler = deadLetterHandler ?? NullDeadLetterHandler<TKey, TValue>.Instance;

        var retryPolicy = new ExponentialBackoffRetryPolicy<TKey, TValue>(
            configuration.RetryMaxAttempts,
            configuration.RetryInitialDelay,
            effectiveDeadLetterHandler,
            metrics,
            _loggerFactory.CreateLogger("KafkaHighThroughput.Consumer.RetryPolicy"),
            configuration.PoisonMessageBehavior,
            configuration.HandlerTimeout);

        var accumulator = new SizeOrLingerBatchAccumulator<TKey, TValue>(settings.BatchMaxSize, settings.BatchMaxLinger);

        IBatchProcessor<TKey, TValue> processor = configuration.ProcessingMode switch
        {
            BatchProcessingMode.OrderedByPartition =>
                new OrderedByPartitionBatchProcessor<TKey, TValue>(settings.MaxDegreeOfParallelism, retryPolicy),
            _ => new ParallelBatchProcessor<TKey, TValue>(settings.MaxDegreeOfParallelism, retryPolicy),
        };

        IDisposable? lagMonitorRegistration = null;
        try
        {
            lagMonitorRegistration = healthState is null
                ? null
                : _lagMonitor?.Register(
                    consumerName,
                    settings.ConsumerConfig,
                    metrics,
                    healthState);

            return new KafkaBatchConsumerHost<TKey, TValue>(
                settings,
                accumulator,
                processor,
                metrics,
                _loggerFactory,
                consumerName: consumerName,
                healthState: healthState,
                keyDeserializer: keyDeserializer,
                valueDeserializer: valueDeserializer,
                lagMonitorRegistration: lagMonitorRegistration,
                reportCachedLag: lagMonitorRegistration is null);
        }
        catch
        {
            try
            {
                lagMonitorRegistration?.Dispose();
            }
            catch
            {
                // Preserve the worker construction failure as the primary exception.
            }
            metrics.Dispose();
            throw;
        }
    }
}

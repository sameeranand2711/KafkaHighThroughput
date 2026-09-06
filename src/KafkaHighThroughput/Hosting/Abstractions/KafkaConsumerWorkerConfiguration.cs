using KafkaHighThroughput.Consumer.Abstractions;
using KafkaHighThroughput.Consumer.Configuration;

namespace KafkaHighThroughput.Hosting.Abstractions;

/// <summary>
/// Complete runtime configuration for one hosted consumer, including Kafka settings
/// and processing, retry, poison-message, and handler-timeout behavior.
/// </summary>
public sealed class KafkaConsumerWorkerConfiguration
{
    /// <summary>Kafka connection, buffering, batching, and shutdown settings.</summary>
    public required KafkaConsumerSettings Settings { get; init; }

    /// <summary>Concurrency and ordering strategy for each batch.</summary>
    public BatchProcessingMode ProcessingMode { get; init; } = BatchProcessingMode.Parallel;

    /// <summary>Total handler attempts, including the first attempt.</summary>
    public int RetryMaxAttempts { get; init; } = 3;

    /// <summary>Initial delay used by exponential retry backoff.</summary>
    public TimeSpan RetryInitialDelay { get; init; } = TimeSpan.FromMilliseconds(100);

    /// <summary>Behavior after handler retries and dead-letter handling are exhausted.</summary>
    public PoisonMessageBehavior PoisonMessageBehavior { get; init; } = PoisonMessageBehavior.StopConsumer;

    /// <summary>Optional cooperative timeout for each handler attempt.</summary>
    public TimeSpan? HandlerTimeout { get; init; }
}

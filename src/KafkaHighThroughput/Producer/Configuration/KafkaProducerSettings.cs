using Confluent.Kafka;

namespace KafkaHighThroughput.Producer.Configuration;

/// <summary>
/// Configures one library producer. Kafka-native options remain in
/// <see cref="ProducerConfig"/>; this type adds library buffering, sharding, and metrics.
/// </summary>
public sealed class KafkaProducerSettings
{
    /// <summary>
    /// Native Confluent producer configuration for one Kafka cluster.
    /// </summary>
    public required ProducerConfig ProducerConfig { get; init; }

    /// <summary>
    /// Capacity of the bounded library channel. Calls wait for capacity when it is full.
    /// Keep it at or below the native message-count limit as a practical starting point.
    /// </summary>
    public int ChannelCapacity { get; init; } = 10_000;

    /// <summary>
    /// Enables multiple native producer handles. Leave disabled unless measurement shows
    /// that one long-lived Confluent producer is the bottleneck.
    /// </summary>
    public bool EnableSharding { get; init; } = false;

    /// <summary>Native producer handle count when <see cref="EnableSharding"/> is enabled.</summary>
    public int ShardCount { get; init; } = 2;

    /// <summary>
    /// Enables in-memory produced, delivered, and failed counters.
    /// </summary>
    public bool EnableMetrics { get; init; } = true;
}

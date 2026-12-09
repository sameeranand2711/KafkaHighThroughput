using Confluent.Kafka;

namespace KafkaHighThroughput.Producer.Configuration;

/// <summary>
/// Configures one library producer. Kafka-native options remain in
/// <see cref="ProducerConfig"/>; this type adds library buffering and metrics.
/// </summary>
public sealed class KafkaProducerSettings
{
    /// <summary>
    /// Native Confluent producer configuration for one Kafka cluster.
    /// </summary>
    public required ProducerConfig ProducerConfig { get; init; }

    /// <summary>
    /// Capacity of the bounded library channel. Calls wait for capacity when it is full.
    /// Size this as a memory budget: capacity multiplied by the largest retained payload
    /// must fit comfortably in the process alongside librdkafka's native queue.
    /// </summary>
    public int ChannelCapacity { get; init; } = 256;

    /// <summary>
    /// Reserved for compatibility. Enabling sharding is rejected because multiple handles
    /// cannot preserve ordering for records that Kafka maps to the same partition.
    /// </summary>
    public bool EnableSharding { get; init; } = false;

    /// <summary>Reserved for compatibility; sharding is not supported.</summary>
    public int ShardCount { get; init; } = 2;

    /// <summary>
    /// Enables in-memory produced, delivered, and failed counters.
    /// </summary>
    public bool EnableMetrics { get; init; } = true;
}

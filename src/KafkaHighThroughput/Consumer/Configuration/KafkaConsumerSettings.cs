using Confluent.Kafka;
using KafkaHighThroughput.Consumer.Abstractions;

namespace KafkaHighThroughput.Consumer.Configuration;

/// <summary>
/// Configures one lower-level consumer pipeline. Kafka-native options remain in
/// <see cref="ConsumerConfig"/>; this type adds library buffering, batching, and shutdown.
/// </summary>
public sealed class KafkaConsumerSettings
{
    /// <summary>
    /// Native Confluent consumer configuration. Auto commit must be disabled because the
    /// library commits acknowledged offsets through the consumer owner.
    /// </summary>
    public required ConsumerConfig ConsumerConfig { get; init; }

    /// <summary>Topics to subscribe to.</summary>
    public required IReadOnlyList<string> Topics { get; init; }

    /// <summary>
    /// Capacity of the bounded channel between polling and batch processing. When both
    /// this channel and the deferred buffer fill, assignments are paused while polling continues.
    /// </summary>
    public int ChannelCapacity { get; init; } = 20_000;

    /// <summary>
    /// Capacity for records already consumed but not immediately accepted by the data
    /// channel. Reaching this shared bound pauses current assignments.
    /// </summary>
    public int DeferredBufferCapacity { get; init; } = 256;

    /// <summary>Maximum number of messages to accumulate before flushing a batch.</summary>
    public int BatchMaxSize { get; init; } = 5_000;

    /// <summary>Maximum time to wait to fill a batch before flushing a partial one.</summary>
    public TimeSpan BatchMaxLinger { get; init; } = TimeSpan.FromMilliseconds(200);

    /// <summary>Poll timeout per Consume() call in the owner's loop.</summary>
    public TimeSpan PollTimeout { get; init; } = TimeSpan.FromMilliseconds(100);

    /// <summary>Degree of parallelism used by the built-in parallel/ordered batch processors.</summary>
    public int MaxDegreeOfParallelism { get; init; } = Environment.ProcessorCount * 2;

    /// <summary>
    /// One monotonic budget for draining in-flight processing and owner commands. A
    /// graceful native close may exceed it because that operation is not cancellable.
    /// </summary>
    public TimeSpan ShutdownDrainTimeout { get; init; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Controls whether shutdown performs a native group leave. Bounded mode skips native
    /// close after draining and may cause uncommitted records to replay.
    /// </summary>
    public ConsumerShutdownMode ShutdownMode { get; init; } = ConsumerShutdownMode.Graceful;
}

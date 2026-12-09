using Confluent.Kafka;

namespace KafkaHighThroughput.Consumer.Internal;

/// <summary>
/// A command applied on the consumer-owner task, preserving exclusive access to the
/// native consumer and serialization with rebalance callbacks.
/// </summary>
internal abstract class OwnerCommand
{
    private OwnerCommand() { }

    /// <summary>
    /// Requests a commit using Kafka's next-offset-to-read convention.
    /// </summary>
    public sealed class Commit : OwnerCommand
    {
        public required IReadOnlyDictionary<TopicPartition, LeasedOffset> Offsets { get; init; }
    }

    /// <summary>
    /// Reports a completed offset for revocation commits and backlog-based resume decisions.
    /// </summary>
    public sealed class Acknowledge : OwnerCommand
    {
        public required TopicPartition Partition { get; init; }
        public required Offset Offset { get; init; }
        public required AssignmentLease Lease { get; init; }
    }
}

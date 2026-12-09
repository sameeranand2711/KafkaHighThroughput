using Confluent.Kafka;

namespace KafkaHighThroughput.Consumer.Internal;

/// <summary>A next-offset-to-read value tied to the assignment that processed it.</summary>
internal readonly record struct LeasedOffset(Offset Offset, AssignmentLease Lease);

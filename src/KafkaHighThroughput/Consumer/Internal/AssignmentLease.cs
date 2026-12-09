namespace KafkaHighThroughput.Consumer.Internal;

/// <summary>Identifies one continuous ownership generation for a topic partition.</summary>
internal readonly record struct AssignmentLease(long Value);

using Confluent.Kafka;

namespace KafkaHighThroughput.Consumer.Internal;

/// <summary>A consumed record together with the assignment generation that dispatched it.</summary>
internal readonly record struct OwnedRecord<TKey, TValue>(
    ConsumeResult<TKey, TValue> Message,
    AssignmentLease Lease);

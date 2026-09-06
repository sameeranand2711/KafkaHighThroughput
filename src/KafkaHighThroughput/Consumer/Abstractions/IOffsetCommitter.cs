using Confluent.Kafka;

namespace KafkaHighThroughput.Consumer.Abstractions;

/// <summary>
/// Submits offsets through the consumer's exclusive owner path. Custom pipelines must
/// preserve this ownership rule and must not commit through the native consumer concurrently.
/// </summary>
public interface IOffsetCommitter
{
    /// <summary>
    /// Commits per-partition next offsets (last processed offset plus one).
    /// </summary>
    ValueTask CommitAsync(IReadOnlyDictionary<TopicPartition, Offset> offsets, CancellationToken cancellationToken);
}

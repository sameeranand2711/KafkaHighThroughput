using Confluent.Kafka;

namespace KafkaHighThroughput.Consumer.Internal;

/// <summary>
/// Tracks the highest offset seen per partition within a batch, in a single linear
/// pass, using a dictionary that is cleared and reused across batches rather than
/// reallocated - avoiding the GroupBy/Select/ToList allocation pattern that would
/// otherwise run several times a second at high message batch sizes.
/// </summary>
internal sealed class OffsetTracker
{
    // TopicPartition has value-type-like equality (overrides Equals/GetHashCode), so
    // it's a safe and efficient dictionary key without needing a custom comparer.
    private readonly Dictionary<TopicPartition, Offset> _maxOffsets = new();
    private readonly Dictionary<TopicPartition, LeasedOffset> _leasedOffsets = new();

    /// <summary>
    /// Scans the batch once, recording the highest offset per partition. Call
    /// <see cref="Reset"/> before reusing the tracker for the next batch.
    /// </summary>
    public void Track<TKey, TValue>(IReadOnlyList<ConsumeResult<TKey, TValue>> batch)
    {
        for (int i = 0; i < batch.Count; i++)
        {
            var result = batch[i];
            var partition = result.TopicPartition;
            var offset = result.Offset;

            // Confluent.Kafka's commit convention is "next offset to read", i.e. last
            // consumed offset + 1. We store that directly so OffsetCommitter needs no
            // further transformation.
            var nextOffset = new Offset(offset.Value + 1);

            if (!_maxOffsets.TryGetValue(partition, out var current) || nextOffset.Value > current.Value)
            {
                _maxOffsets[partition] = nextOffset;
            }
        }
    }

    public void Track<TKey, TValue>(
        IReadOnlyList<ConsumeResult<TKey, TValue>> batch,
        IReadOnlyDictionary<ConsumeResult<TKey, TValue>, AssignmentLease> leases)
    {
        Track(batch);
        for (var index = 0; index < batch.Count; index++)
        {
            var result = batch[index];
            var nextOffset = new Offset(result.Offset.Value + 1);
            if (!_leasedOffsets.TryGetValue(result.TopicPartition, out var current) ||
                nextOffset.Value > current.Offset.Value)
            {
                _leasedOffsets[result.TopicPartition] = new LeasedOffset(nextOffset, leases[result]);
            }
        }
    }

    /// <summary>The current per-partition max-offset map. Valid until the next <see cref="Reset"/>.</summary>
    public IReadOnlyDictionary<TopicPartition, Offset> CurrentOffsets => _maxOffsets;
    public IReadOnlyDictionary<TopicPartition, LeasedOffset> CurrentLeasedOffsets => _leasedOffsets;

    /// <summary>Clears tracked state for reuse with the next batch. Reuses the existing dictionary's backing storage.</summary>
    public void Reset()
    {
        _maxOffsets.Clear();
        _leasedOffsets.Clear();
    }
}

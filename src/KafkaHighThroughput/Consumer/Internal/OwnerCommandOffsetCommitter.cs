using Confluent.Kafka;
using KafkaHighThroughput.Consumer.Abstractions;

namespace KafkaHighThroughput.Consumer.Internal;

/// <summary>
/// Commits offsets by sending an <see cref="OwnerCommand.Commit"/> through
/// <see cref="ConsumerOwner{TKey,TValue}"/>'s command channel - never by calling
/// <see cref="IConsumer{TKey,TValue}"/> directly. The consumer is exclusively owned by
/// the owner's task, so built-in commits go through that one channel to stay race-free
/// relative to rebalance callbacks.
/// </summary>
internal sealed class OwnerCommandOffsetCommitter<TKey, TValue> : IOffsetCommitter
{
    private readonly ConsumerOwner<TKey, TValue> _owner;

    public OwnerCommandOffsetCommitter(ConsumerOwner<TKey, TValue> owner)
    {
        _owner = owner;
    }

    public ValueTask CommitAsync(IReadOnlyDictionary<TopicPartition, Offset> offsets, CancellationToken cancellationToken)
        => ValueTask.FromException(new InvalidOperationException(
            "The built-in owner committer requires assignment leases. Use CommitLeasedAsync from the consumer pipeline."));

    internal ValueTask CommitLeasedAsync(
        IReadOnlyDictionary<TopicPartition, LeasedOffset> offsets,
        CancellationToken cancellationToken)
    {
        if (offsets.Count == 0) return ValueTask.CompletedTask;

        // The caller reuses and clears its OffsetTracker dictionary immediately
        // after this asynchronous handoff. Snapshot here so the owner observes the
        // offsets that belonged to this batch rather than an emptied or subsequently
        // mutated dictionary.
        var snapshot = new Dictionary<TopicPartition, LeasedOffset>(offsets);
        return _owner.SendCommandAsync(new OwnerCommand.Commit { Offsets = snapshot }, cancellationToken);
    }
}

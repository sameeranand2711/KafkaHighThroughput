using Confluent.Kafka;

namespace KafkaHighThroughput.Consumer.Internal;

/// <summary>
/// Tracks dispatched, acknowledged, and committed offsets for one partition. It deliberately
/// keeps acknowledgments individually so out-of-order parallel completion cannot advance a commit
/// beyond an unfinished message.
/// </summary>
internal sealed class PartitionProgress
{
    private readonly SortedDictionary<long, bool> _pendingOffsets = new();
    private Offset _committedExclusiveUpTo = Offset.Unset;

    public Offset FirstDispatched { get; private set; } = Offset.Unset;
    public Offset Dispatched { get; private set; } = Offset.Unset;
    public Offset CommittedExclusiveUpTo
    {
        get => _committedExclusiveUpTo;
        set
        {
            if (_committedExclusiveUpTo != Offset.Unset && value.Value <= _committedExclusiveUpTo.Value)
                return;
            _committedExclusiveUpTo = value;
            while (_pendingOffsets.Count > 0 && _pendingOffsets.First().Key < value.Value)
                _pendingOffsets.Remove(_pendingOffsets.First().Key);
        }
    }

    internal int PendingOffsetCount => _pendingOffsets.Count;

    public void MarkDispatched(Offset offset)
    {
        if (FirstDispatched == Offset.Unset)
            FirstDispatched = offset;
        if (Dispatched == Offset.Unset || offset.Value > Dispatched.Value)
            Dispatched = offset;
        if (CommittedExclusiveUpTo == Offset.Unset || offset.Value >= CommittedExclusiveUpTo.Value)
            _pendingOffsets.TryAdd(offset.Value, false);
    }

    public void MarkAcknowledged(Offset offset)
    {
        // Ignore late/duplicate acknowledgements for already committed records.
        if (_pendingOffsets.ContainsKey(offset.Value))
            _pendingOffsets[offset.Value] = true;
    }

    /// <summary>Computes the acknowledged prefix of delivered records without consuming it.</summary>
    public Offset ComputeContiguousCompletedOffset()
    {
        var completed = Offset.Unset;
        // Compaction and aborted transactions can leave gaps in Kafka offsets.
        // Only a dispatched but unfinished record blocks the safe prefix.
        foreach (var (offset, acknowledged) in _pendingOffsets)
        {
            if (!acknowledged)
                break;
            completed = new Offset(offset + 1);
        }
        // Retain progress until the broker confirms a successful commit.
        return completed;
    }
}

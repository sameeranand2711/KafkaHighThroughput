using Confluent.Kafka;

namespace KafkaHighThroughput.Consumer.Internal;

/// <summary>
/// Tracks dispatched, acknowledged, and committed offsets for one partition. It deliberately
/// keeps acknowledgments individually so out-of-order parallel completion cannot advance a commit
/// beyond an unfinished message.
/// </summary>
internal sealed class PartitionProgress
{
    private readonly SortedSet<long> _acknowledgedOffsets = new();

    public Offset FirstDispatched { get; private set; } = Offset.Unset;
    public Offset Dispatched { get; private set; } = Offset.Unset;
    public Offset CommittedExclusiveUpTo { get; set; } = Offset.Unset;

    public void MarkDispatched(Offset offset)
    {
        if (FirstDispatched == Offset.Unset)
            FirstDispatched = offset;
        if (Dispatched == Offset.Unset || offset.Value > Dispatched.Value)
            Dispatched = offset;
    }

    public void MarkAcknowledged(Offset offset) => _acknowledgedOffsets.Add(offset.Value);

    /// <summary>Computes and consumes the longest safe contiguous acknowledged prefix.</summary>
    public Offset ComputeContiguousCompletedOffset()
    {
        if (_acknowledgedOffsets.Count == 0 || FirstDispatched == Offset.Unset)
            return Offset.Unset;

        var floor = CommittedExclusiveUpTo == Offset.Unset
            ? FirstDispatched.Value
            : CommittedExclusiveUpTo.Value;
        var contiguousUpTo = floor - 1;

        while (_acknowledgedOffsets.Remove(contiguousUpTo + 1))
            contiguousUpTo++;

        return contiguousUpTo < floor
            ? Offset.Unset
            : new Offset(contiguousUpTo + 1);
    }
}

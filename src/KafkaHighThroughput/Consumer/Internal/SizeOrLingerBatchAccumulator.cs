using Confluent.Kafka;
using KafkaHighThroughput.Consumer.Abstractions;

namespace KafkaHighThroughput.Consumer.Internal;

/// <summary>
/// Size-or-linger batch accumulator. Flushes when either the configured max size is
/// reached, or the configured linger time has elapsed since the last flush -
/// whichever comes first. A pure state machine with no I/O, making it trivial to unit
/// test (feed it messages, assert ShouldFlush() transitions).
/// </summary>
internal sealed class SizeOrLingerBatchAccumulator<TKey, TValue> : IBatchAccumulator<TKey, TValue>
{
    private readonly int _maxSize;
    private readonly TimeSpan _maxLinger;
    private readonly System.Diagnostics.Stopwatch _lingerTimer = System.Diagnostics.Stopwatch.StartNew();
    private List<ConsumeResult<TKey, TValue>> _buffer;

    public SizeOrLingerBatchAccumulator(int maxSize, TimeSpan maxLinger)
    {
        _maxSize = maxSize;
        _maxLinger = maxLinger;
        _buffer = new List<ConsumeResult<TKey, TValue>>(maxSize);
    }

    public int Count => _buffer.Count;

    public void Add(ConsumeResult<TKey, TValue> message) => _buffer.Add(message);

    public bool ShouldFlush()
        => _buffer.Count > 0 && (_buffer.Count >= _maxSize || _lingerTimer.Elapsed >= _maxLinger);

    public TimeSpan TimeUntilNextFlushCheck
    {
        get
        {
            if (_buffer.Count == 0) return System.Threading.Timeout.InfiniteTimeSpan;

            var remaining = _maxLinger - _lingerTimer.Elapsed;
            return remaining > TimeSpan.Zero ? remaining : TimeSpan.Zero;
        }
    }

    public IReadOnlyList<ConsumeResult<TKey, TValue>> Drain()
    {
        // Swap in a fresh list sized for the next batch rather than clearing and
        // reusing the same instance - the returned list may still be referenced by
        // an in-flight processing Task after this method returns (e.g. handed to
        // Parallel.ForEachAsync), so mutating a shared instance in place would be
        // unsafe. This is one allocation per batch (not per message), a deliberate
        // tradeoff for correctness.
        var drained = _buffer;
        _buffer = new List<ConsumeResult<TKey, TValue>>(_maxSize);
        _lingerTimer.Restart();
        return drained;
    }
}

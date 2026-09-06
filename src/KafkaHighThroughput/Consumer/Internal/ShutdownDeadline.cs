using System.Diagnostics;

namespace KafkaHighThroughput.Consumer.Internal;

/// <summary>
/// One monotonic, start-once deadline shared by the consumer owner and batch host.
/// It is internal so the public shutdown surface remains one timeout plus one mode.
/// </summary>
internal sealed class ShutdownDeadline
{
    private const long NotStarted = long.MinValue;
    private readonly TimeSpan _budget;
    private long _startedTimestamp = NotStarted;

    public ShutdownDeadline(TimeSpan budget) => _budget = budget;

    public void Start() =>
        Interlocked.CompareExchange(ref _startedTimestamp, Stopwatch.GetTimestamp(), NotStarted);

    public TimeSpan Remaining
    {
        get
        {
            var started = Volatile.Read(ref _startedTimestamp);
            if (started == NotStarted)
                return _budget;

            var remaining = _budget - Stopwatch.GetElapsedTime(started);
            return remaining > TimeSpan.Zero ? remaining : TimeSpan.Zero;
        }
    }

    public bool IsExpired => Remaining == TimeSpan.Zero;
}

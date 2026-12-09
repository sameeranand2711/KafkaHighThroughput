using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using KafkaHighThroughput.Consumer.Abstractions;
using KafkaHighThroughput.Diagnostics;

namespace KafkaHighThroughput.Consumer.Internal;

/// <summary>
/// Consumer metrics backed by <see cref="System.Diagnostics.Metrics"/>. Lag is an
/// observable snapshot per partition rather than an accumulating counter.
/// </summary>
internal sealed class DiagnosticsConsumerMetrics : IConsumerMetrics, IDisposable
{
    public const string MeterName = KafkaDiagnostics.ConsumerMeterName;

    private readonly Meter _meter;
    private readonly Counter<long> _consumed;
    private readonly Counter<long> _processed;
    private readonly Counter<long> _processingFailed;
    private readonly Histogram<int> _batchSize;
    private readonly Histogram<double> _processingLatencyMs;
    private readonly Histogram<double> _commitLatencyMs;
    private readonly Counter<long> _commitFailures;
    private readonly ObservableGauge<long> _lag;
    private readonly Counter<long> _partitionsPaused;
    private readonly Counter<long> _partitionsResumed;
    private readonly ObservableGauge<int> _queueDepth;
    private readonly Counter<long> _retries;
    private readonly Counter<long> _deadLetters;
    private readonly Counter<long> _rebalances;
    private readonly Counter<long> _commitSuccesses;
    private readonly ObservableGauge<double> _lastPollAgeMs;
    private readonly string _consumerName;
    private readonly KeyValuePair<string, object?> _consumerTag;
    private int _currentQueueDepth;
    private long _lastPollTimestamp;

    // The owner updates this collection while the metrics callback may read it.
    private readonly ConcurrentDictionary<(string Topic, int Partition), long> _lastKnownLag = new();

    public DiagnosticsConsumerMetrics(IMeterFactory? meterFactory = null, string consumerName = "default")
    {
        _consumerName = consumerName;
        _consumerTag = new("consumer", consumerName);
        _meter = meterFactory?.Create(MeterName) ?? new Meter(MeterName);

        _consumed = _meter.CreateCounter<long>("kafka.consumer.messages_consumed");
        _processed = _meter.CreateCounter<long>("kafka.consumer.messages_processed");
        _processingFailed = _meter.CreateCounter<long>("kafka.consumer.messages_failed");
        _batchSize = _meter.CreateHistogram<int>("kafka.consumer.batch_size");
        _processingLatencyMs = _meter.CreateHistogram<double>("kafka.consumer.processing_latency_ms");
        _commitLatencyMs = _meter.CreateHistogram<double>("kafka.consumer.commit_latency_ms");
        _commitFailures = _meter.CreateCounter<long>("kafka.consumer.commit_failures");
        _partitionsPaused = _meter.CreateCounter<long>("kafka.consumer.partitions_paused");
        _partitionsResumed = _meter.CreateCounter<long>("kafka.consumer.partitions_resumed");
        _retries = _meter.CreateCounter<long>("kafka.consumer.retries");
        _deadLetters = _meter.CreateCounter<long>("kafka.consumer.dead_letters");
        _rebalances = _meter.CreateCounter<long>("kafka.consumer.rebalances");
        _commitSuccesses = _meter.CreateCounter<long>("kafka.consumer.commit_successes");
        _queueDepth = _meter.CreateObservableGauge(
            "kafka.consumer.queue_depth",
            () => new Measurement<int>(Volatile.Read(ref _currentQueueDepth), _consumerTag),
            unit: "messages");
        _lastPollAgeMs = _meter.CreateObservableGauge(
            "kafka.consumer.last_poll_age_ms",
            ObserveLastPollAge,
            unit: "ms");

        _lag = _meter.CreateObservableGauge(
            "kafka.consumer.lag",
            ObserveLag,
            unit: "messages",
            description: "Current consumer lag (high watermark - current offset) per partition, as of the last RecordLag call.");
    }

    public void RecordConsumed(int count = 1) => _consumed.Add(count, _consumerTag);
    public void RecordProcessed(int count = 1) => _processed.Add(count, _consumerTag);
    public void RecordProcessingFailed(int count = 1) => _processingFailed.Add(count, _consumerTag);
    public void RecordBatchSize(int size) => _batchSize.Record(size, _consumerTag);
    public void RecordProcessingLatency(TimeSpan elapsed) => _processingLatencyMs.Record(elapsed.TotalMilliseconds, _consumerTag);
    public void RecordCommitLatency(TimeSpan elapsed) => _commitLatencyMs.Record(elapsed.TotalMilliseconds, _consumerTag);
    public void RecordCommitFailure() => _commitFailures.Add(1, _consumerTag);

    public void RecordLag(string topic, int partition, long lag) =>
        _lastKnownLag[(topic, partition)] = lag;

    internal int RetainedLagPartitionCount => _lastKnownLag.Count;

    internal void ForgetPartition(string topic, int partition) =>
        _lastKnownLag.TryRemove((topic, partition), out _);

    public void RecordPartitionPaused(string topic, int partition) =>
        _partitionsPaused.Add(1, _consumerTag, new("topic", topic), new("partition", partition));

    public void RecordPartitionResumed(string topic, int partition) =>
        _partitionsResumed.Add(1, _consumerTag, new("topic", topic), new("partition", partition));
    public void RecordQueueDepth(int depth) => Interlocked.Exchange(ref _currentQueueDepth, depth);
    public void RecordRetry(string topic) => _retries.Add(1, _consumerTag, new("topic", topic));
    public void RecordDeadLetter(string topic) => _deadLetters.Add(1, _consumerTag, new("topic", topic));
    public void RecordRebalance(string kind) => _rebalances.Add(1, _consumerTag, new("kind", kind));
    public void RecordCommitSuccess() => _commitSuccesses.Add(1, _consumerTag);
    public void RecordPoll() => Interlocked.Exchange(ref _lastPollTimestamp, System.Diagnostics.Stopwatch.GetTimestamp());

    private IEnumerable<Measurement<long>> ObserveLag()
    {
        foreach (var ((topic, partition), lag) in _lastKnownLag)
        {
            yield return new Measurement<long>(
                lag,
                new KeyValuePair<string, object?>("consumer", _consumerName),
                new KeyValuePair<string, object?>("topic", topic),
                new KeyValuePair<string, object?>("partition", partition));
        }
    }

    private Measurement<double> ObserveLastPollAge()
    {
        var timestamp = Interlocked.Read(ref _lastPollTimestamp);
        var age = timestamp == 0
            ? double.PositiveInfinity
            : System.Diagnostics.Stopwatch.GetElapsedTime(timestamp).TotalMilliseconds;
        return new Measurement<double>(age, _consumerTag);
    }

    public void Dispose() => _meter.Dispose();
}

/// <summary>No-op metrics for when observability overhead isn't wanted (e.g. in unit tests).</summary>
internal sealed class NullConsumerMetrics : IConsumerMetrics
{
    public static readonly NullConsumerMetrics Instance = new();
    private NullConsumerMetrics() { }

    public void RecordConsumed(int count = 1) { }
    public void RecordProcessed(int count = 1) { }
    public void RecordProcessingFailed(int count = 1) { }
    public void RecordBatchSize(int size) { }
    public void RecordProcessingLatency(TimeSpan elapsed) { }
    public void RecordCommitLatency(TimeSpan elapsed) { }
    public void RecordCommitFailure() { }
    public void RecordLag(string topic, int partition, long lag) { }
    public void RecordPartitionPaused(string topic, int partition) { }
    public void RecordPartitionResumed(string topic, int partition) { }
    public void RecordQueueDepth(int depth) { }
    public void RecordRetry(string topic) { }
    public void RecordDeadLetter(string topic) { }
    public void RecordRebalance(string kind) { }
    public void RecordCommitSuccess() { }
    public void RecordPoll() { }
}

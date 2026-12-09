using System.Collections.Concurrent;
using Confluent.Kafka;

namespace KafkaHighThroughput.Hosting.Health;

internal sealed class KafkaHealthRegistry : IDisposable
{
    private readonly ConcurrentDictionary<string, KafkaProducerHealthState> _producers =
        new(StringComparer.OrdinalIgnoreCase);
    private readonly ConcurrentDictionary<string, KafkaConsumerHealthState> _consumers =
        new(StringComparer.OrdinalIgnoreCase);

    public KafkaProducerHealthState GetProducer(string name) =>
        _producers.GetOrAdd(name, static value => new KafkaProducerHealthState(value));

    public KafkaConsumerHealthState GetConsumer(string name) =>
        _consumers.GetOrAdd(name, static value => new KafkaConsumerHealthState(value));

    public IReadOnlyCollection<KafkaProducerHealthSnapshot> ProducerSnapshots =>
        _producers.Values.Select(static state => state.Snapshot()).ToArray();

    public IReadOnlyCollection<KafkaConsumerHealthSnapshot> ConsumerSnapshots =>
        _consumers.Values.Select(static state => state.Snapshot()).ToArray();

    public IReadOnlyCollection<KafkaProducerHealthState> ProducerStates => _producers.Values.ToArray();
    public IReadOnlyCollection<KafkaConsumerHealthState> ConsumerStates => _consumers.Values.ToArray();

    public void Dispose()
    {
        foreach (var state in _producers.Values)
            state.Dispose();
        foreach (var state in _consumers.Values)
            state.Dispose();
    }
}

internal sealed class KafkaProducerHealthState : IDisposable
{
    private Exception? _fatalException;
    private Exception? _deliveryException;
    private KafkaConnectivityProbe? _connectivityProbe;

    public KafkaProducerHealthState(string name) => Name = name;
    public string Name { get; }
    public void MarkFatal(Exception exception) => Interlocked.CompareExchange(ref _fatalException, exception, null);
    public void MarkDeliveryFailure(Error error) =>
        Interlocked.Exchange(ref _deliveryException, new KafkaException(error));
    public void MarkDeliverySuccess() => Interlocked.Exchange(ref _deliveryException, null);
    public void Configure(ClientConfig config)
    {
        var candidate = new KafkaConnectivityProbe(config);
        if (Interlocked.CompareExchange(ref _connectivityProbe, candidate, null) is not null)
            candidate.Dispose();
    }
    public Task<Exception?> CheckConnectivityAsync(KafkaHealthCheckOptions options, CancellationToken cancellationToken) =>
        _connectivityProbe?.CheckAsync(options.KafkaRequestTimeout, options.ConnectivityCacheDuration, cancellationToken)
        ?? Task.FromResult<Exception?>(new InvalidOperationException($"Kafka producer '{Name}' is not initialized."));
    public KafkaProducerHealthSnapshot Snapshot() => new(
        Name,
        Volatile.Read(ref _fatalException),
        Volatile.Read(ref _deliveryException));
    public void Dispose() => Interlocked.Exchange(ref _connectivityProbe, null)?.Dispose();
}

internal sealed record KafkaProducerHealthSnapshot(
    string Name,
    Exception? FatalException,
    Exception? DeliveryException);

internal sealed class KafkaConsumerHealthState : IDisposable
{
    private readonly object _sync = new();
    private readonly HashSet<TopicPartition> _assignments = new();
    private long _lastPollUtcTicks;
    private readonly Dictionary<TopicPartition, long> _partitionLag = new();
    private Exception? _fatalException;
    private bool _running;
    private KafkaConnectivityProbe? _connectivityProbe;

    public KafkaConsumerHealthState(string name) => Name = name;
    public string Name { get; }

    public void MarkStarted() { lock (_sync) _running = true; }
    public void MarkStopped() { lock (_sync) _running = false; }
    public void MarkPoll() => Interlocked.Exchange(ref _lastPollUtcTicks, DateTimeOffset.UtcNow.UtcTicks);
    public void MarkFatal(Exception exception) => Interlocked.CompareExchange(ref _fatalException, exception, null);
    public void Configure(ClientConfig config, IEnumerable<string>? requiredTopics = null)
    {
        var candidate = new KafkaConnectivityProbe(config, requiredTopics);
        if (Interlocked.CompareExchange(ref _connectivityProbe, candidate, null) is not null)
            candidate.Dispose();
    }
    public Task<Exception?> CheckConnectivityAsync(KafkaHealthCheckOptions options, CancellationToken cancellationToken) =>
        _connectivityProbe?.CheckAsync(options.KafkaRequestTimeout, options.ConnectivityCacheDuration, cancellationToken)
        ?? Task.FromResult<Exception?>(new InvalidOperationException($"Kafka consumer '{Name}' is not initialized."));
    public void RecordLag(TopicPartition partition, long lag)
    {
        lock (_sync)
        {
            if (_assignments.Contains(partition))
                _partitionLag[partition] = lag;
        }
    }

    public void ForgetLag(TopicPartition partition)
    {
        lock (_sync) _partitionLag.Remove(partition);
    }

    public void Assign(IEnumerable<TopicPartition> partitions)
    {
        lock (_sync)
        {
            foreach (var partition in partitions)
                _assignments.Add(partition);
        }
    }

    public void Revoke(IEnumerable<TopicPartition> partitions)
    {
        lock (_sync)
        {
            foreach (var partition in partitions)
            {
                _assignments.Remove(partition);
                _partitionLag.Remove(partition);
            }
        }
    }

    public IReadOnlyList<TopicPartition> AssignmentSnapshot()
    {
        lock (_sync) return _assignments.ToArray();
    }

    public KafkaConsumerHealthSnapshot Snapshot()
    {
        lock (_sync)
        {
            var ticks = Interlocked.Read(ref _lastPollUtcTicks);
            return new KafkaConsumerHealthSnapshot(
                Name,
                _running,
                ticks == 0 ? null : new DateTimeOffset(ticks, TimeSpan.Zero),
                _assignments.Count,
                _partitionLag.Count == 0 ? -1 : _partitionLag.Values.Max(),
                Volatile.Read(ref _fatalException));
        }
    }

    public void Dispose() => Interlocked.Exchange(ref _connectivityProbe, null)?.Dispose();
}

internal sealed record KafkaConsumerHealthSnapshot(
    string Name,
    bool Running,
    DateTimeOffset? LastSuccessfulPollUtc,
    int AssignedPartitionCount,
    long MaximumObservedLag,
    Exception? FatalException);

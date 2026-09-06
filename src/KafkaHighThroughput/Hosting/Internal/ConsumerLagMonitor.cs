using System.Collections.Concurrent;
using Confluent.Kafka;
using KafkaHighThroughput.Consumer.Abstractions;
using KafkaHighThroughput.Consumer.Internal;
using KafkaHighThroughput.Hosting.Health;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace KafkaHighThroughput.Hosting.Internal;

internal sealed record ConsumerLagMonitorSettings(TimeSpan Interval, TimeSpan RequestTimeout);

internal interface IConsumerLagRegistrationSink
{
    IDisposable? Register(
        string consumerName,
        ConsumerConfig consumerConfig,
        IConsumerMetrics metrics,
        KafkaConsumerHealthState healthState);
}

internal interface IConsumerLagClientFactory
{
    IConsumerLagClient Create(ConsumerConfig consumerConfig);
}

internal interface IConsumerLagClient : IDisposable
{
    Task<IReadOnlyDictionary<TopicPartition, Offset>> GetLatestOffsetsAsync(
        IReadOnlyList<TopicPartition> partitions,
        TimeSpan requestTimeout);

    Task<IReadOnlyDictionary<TopicPartition, Offset>> GetCommittedOffsetsAsync(
        string groupId,
        IReadOnlyList<TopicPartition> partitions,
        TimeSpan requestTimeout);
}

/// <summary>
/// Samples committed consumer-group lag away from consumer owner threads. Monitoring
/// failures are isolated from record consumption and rate-limited in logs.
/// </summary>
internal sealed class ConsumerLagMonitor : BackgroundService, IConsumerLagRegistrationSink
{
    private readonly ConcurrentDictionary<long, Registration> _registrations = new();
    private readonly ConsumerLagMonitorSettings _settings;
    private readonly IConsumerLagClientFactory _clientFactory;
    private readonly ILogger<ConsumerLagMonitor> _logger;
    private long _nextRegistrationId;

    public ConsumerLagMonitor(
        ConsumerLagMonitorSettings settings,
        IConsumerLagClientFactory clientFactory,
        ILogger<ConsumerLagMonitor> logger)
    {
        _settings = settings;
        _clientFactory = clientFactory;
        _logger = logger;
    }

    public IDisposable? Register(
        string consumerName,
        ConsumerConfig consumerConfig,
        IConsumerMetrics metrics,
        KafkaConsumerHealthState healthState)
    {
        var groupId = consumerConfig.GroupId;
        if (string.IsNullOrWhiteSpace(groupId))
        {
            _logger.LogWarning(
                "Consumer lag monitoring is disabled for '{ConsumerName}' because no group ID is configured",
                consumerName);
            return null;
        }

        try
        {
            var id = Interlocked.Increment(ref _nextRegistrationId);
            var registration = new Registration(
                id,
                consumerName,
                groupId,
                _clientFactory.Create(consumerConfig),
                metrics,
                healthState,
                RemoveRegistration);
            _registrations[id] = registration;
            return registration;
        }
        catch (Exception ex)
        {
            // Lag is observability only. Falling back to cached lag must not prevent
            // the consumer worker from starting.
            _logger.LogWarning(
                ex,
                "Could not create the background lag monitor for consumer '{ConsumerName}'; cached lag reporting will be used",
                consumerName);
            return null;
        }
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var timer = new PeriodicTimer(_settings.Interval);
        try
        {
            while (await timer.WaitForNextTickAsync(stoppingToken))
                await SampleOnceAsync();
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            // Normal host shutdown.
        }
    }

    internal Task SampleOnceAsync()
    {
        var registrations = _registrations.Values.ToArray();
        return Task.WhenAll(registrations.Select(SampleSafelyAsync));
    }

    private async Task SampleSafelyAsync(Registration registration)
    {
        try
        {
            await registration.SampleAsync(_settings.RequestTimeout);
            if (registration.ResetFailureCount())
            {
                _logger.LogInformation(
                    "Consumer lag monitoring recovered for '{ConsumerName}'",
                    registration.ConsumerName);
            }
        }
        catch (Exception ex)
        {
            // Report the first failure and then every sixth consecutive failure. This
            // preserves a useful signal without flooding logs during broker outages.
            var failures = registration.IncrementFailureCount();
            if (failures == 1 || failures % 6 == 0)
            {
                _logger.LogWarning(
                    ex,
                    "Failed to sample committed lag for consumer '{ConsumerName}' ({ConsecutiveFailures} consecutive failure(s)); consumption is unaffected",
                    registration.ConsumerName,
                    failures);
            }
        }
    }

    private void RemoveRegistration(long id) => _registrations.TryRemove(id, out _);

    public override void Dispose()
    {
        foreach (var registration in _registrations.Values.ToArray())
        {
            try
            {
                registration.Dispose();
            }
            catch (Exception ex)
            {
                _logger.LogWarning(
                    ex,
                    "Failed to dispose lag monitoring resources for consumer '{ConsumerName}'",
                    registration.ConsumerName);
            }
        }

        base.Dispose();
    }

    private sealed class Registration : IDisposable
    {
        private readonly SemaphoreSlim _sampleGate = new(1, 1);
        private readonly long _id;
        private readonly string _groupId;
        private readonly IConsumerLagClient _client;
        private readonly IConsumerMetrics _metrics;
        private readonly KafkaConsumerHealthState _healthState;
        private readonly Action<long> _remove;
        private readonly HashSet<TopicPartition> _reportedPartitions = new();
        private int _consecutiveFailures;
        private bool _disposed;

        public Registration(
            long id,
            string consumerName,
            string groupId,
            IConsumerLagClient client,
            IConsumerMetrics metrics,
            KafkaConsumerHealthState healthState,
            Action<long> remove)
        {
            _id = id;
            ConsumerName = consumerName;
            _groupId = groupId;
            _client = client;
            _metrics = metrics;
            _healthState = healthState;
            _remove = remove;
        }

        public string ConsumerName { get; }

        public async Task SampleAsync(TimeSpan requestTimeout)
        {
            await _sampleGate.WaitAsync();
            try
            {
                if (_disposed)
                    return;

                var assignments = _healthState.AssignmentSnapshot();
                ForgetRevokedPartitions(assignments);
                if (assignments.Count == 0)
                    return;

                var latestTask = _client.GetLatestOffsetsAsync(assignments, requestTimeout);
                var committedTask = _client.GetCommittedOffsetsAsync(_groupId, assignments, requestTimeout);
                await Task.WhenAll(latestTask, committedTask);

                var latest = await latestTask;
                var committed = await committedTask;
                var currentAssignments = _healthState.AssignmentSnapshot().ToHashSet();

                foreach (var partition in assignments)
                {
                    if (!currentAssignments.Contains(partition) ||
                        !latest.TryGetValue(partition, out var high) ||
                        !committed.TryGetValue(partition, out var position) ||
                        high == Offset.Unset ||
                        position == Offset.Unset)
                    {
                        ForgetPartition(partition);
                        continue;
                    }

                    var lag = Math.Max(0, high.Value - position.Value);
                    _metrics.RecordLag(partition.Topic, partition.Partition.Value, lag);
                    _healthState.RecordLag(partition, lag);
                    _reportedPartitions.Add(partition);
                }
            }
            finally
            {
                _sampleGate.Release();
            }
        }

        public int IncrementFailureCount() => Interlocked.Increment(ref _consecutiveFailures);

        public bool ResetFailureCount() => Interlocked.Exchange(ref _consecutiveFailures, 0) > 0;

        private void ForgetRevokedPartitions(IReadOnlyList<TopicPartition> assignments)
        {
            var current = assignments.ToHashSet();
            if (_disposed)
                return;

            foreach (var partition in _reportedPartitions.Where(partition => !current.Contains(partition)).ToArray())
                ForgetPartition(partition);
        }

        private void ForgetPartition(TopicPartition partition)
        {
            if (_metrics is DiagnosticsConsumerMetrics diagnostics)
                diagnostics.ForgetPartition(partition.Topic, partition.Partition.Value);
            _healthState.ForgetLag(partition);
            _reportedPartitions.Remove(partition);
        }

        public void Dispose()
        {
            var remove = false;
            _sampleGate.Wait();
            try
            {
                if (_disposed)
                    return;

                _disposed = true;
                remove = true;
                foreach (var partition in _reportedPartitions.ToArray())
                    ForgetPartition(partition);
                _client.Dispose();
            }
            finally
            {
                _sampleGate.Release();
                if (remove)
                    _remove(_id);
            }
        }
    }
}

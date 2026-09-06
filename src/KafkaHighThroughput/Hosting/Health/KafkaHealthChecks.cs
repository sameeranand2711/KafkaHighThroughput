using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Options;

namespace KafkaHighThroughput.Hosting.Health;

internal sealed class KafkaProducerHealthCheck : IHealthCheck
{
    private readonly KafkaHealthRegistry _registry;
    public KafkaProducerHealthCheck(KafkaHealthRegistry registry) => _registry = registry;

    public Task<HealthCheckResult> CheckHealthAsync(
        HealthCheckContext context,
        CancellationToken cancellationToken = default)
    {
        return Task.FromResult(Evaluate(_registry.ProducerSnapshots));
    }

    internal static HealthCheckResult Evaluate(IReadOnlyCollection<KafkaProducerHealthSnapshot> snapshots)
    {
        var faulted = snapshots.Where(static state => state.FatalException is not null).ToArray();
        var data = snapshots.ToDictionary(
            static state => state.Name,
            static state => (object)(state.FatalException?.Message ?? "healthy"),
            StringComparer.OrdinalIgnoreCase);

        return faulted.Length == 0
            ? HealthCheckResult.Healthy("All registered Kafka producers are operational.", data)
            : HealthCheckResult.Unhealthy(
                $"{faulted.Length} Kafka producer(s) reported a fatal fault.",
                faulted[0].FatalException,
                data);
    }
}

internal sealed class KafkaNamedProducerHealthCheck : IHealthCheck
{
    private readonly KafkaHealthRegistry _registry;
    private readonly string _producerName;

    public KafkaNamedProducerHealthCheck(KafkaHealthRegistry registry, string producerName)
    {
        _registry = registry;
        _producerName = producerName;
    }

    public Task<HealthCheckResult> CheckHealthAsync(
        HealthCheckContext context,
        CancellationToken cancellationToken = default)
    {
        var snapshots = _registry.ProducerSnapshots
            .Where(snapshot => string.Equals(snapshot.Name, _producerName, StringComparison.OrdinalIgnoreCase))
            .ToArray();
        return Task.FromResult(snapshots.Length == 0
            ? HealthCheckResult.Unhealthy($"Kafka producer '{_producerName}' is not registered or initialized.")
            : KafkaProducerHealthCheck.Evaluate(snapshots));
    }
}

internal sealed class KafkaConsumerHealthCheck : IHealthCheck
{
    private readonly KafkaHealthRegistry _registry;
    private readonly KafkaHealthCheckOptions _options;

    public KafkaConsumerHealthCheck(
        KafkaHealthRegistry registry,
        IOptions<KafkaHealthCheckOptions> options)
    {
        _registry = registry;
        _options = options.Value;
    }

    public Task<HealthCheckResult> CheckHealthAsync(
        HealthCheckContext context,
        CancellationToken cancellationToken = default)
    {
        return Task.FromResult(Evaluate(_registry.ConsumerSnapshots, _options));
    }

    internal static HealthCheckResult Evaluate(
        IReadOnlyCollection<KafkaConsumerHealthSnapshot> snapshots,
        KafkaHealthCheckOptions options)
    {
        var now = DateTimeOffset.UtcNow;
        var unhealthy = new List<string>();
        var degraded = new List<string>();
        var data = new Dictionary<string, object>(StringComparer.OrdinalIgnoreCase);

        foreach (var state in snapshots)
        {
            var pollAge = state.LastSuccessfulPollUtc is null ? (TimeSpan?)null : now - state.LastSuccessfulPollUtc.Value;
            data[$"{state.Name}.running"] = state.Running;
            data[$"{state.Name}.assigned_partitions"] = state.AssignedPartitionCount;
            data[$"{state.Name}.last_poll_age_ms"] = pollAge?.TotalMilliseconds ?? -1;
            data[$"{state.Name}.maximum_observed_lag"] = state.MaximumObservedLag;

            if (state.FatalException is not null)
                unhealthy.Add($"{state.Name}: fatal fault ({state.FatalException.Message})");
            else if (state.Running && (pollAge is null || pollAge > options.MaximumPollAge))
                unhealthy.Add($"{state.Name}: last successful poll is stale or unavailable");

            if (state.Running && options.RequireConsumerAssignment && state.AssignedPartitionCount == 0)
                degraded.Add($"{state.Name}: no partitions assigned");

            if (options.MaximumHealthyLag is long maximumLag && state.MaximumObservedLag > maximumLag)
                degraded.Add($"{state.Name}: lag {state.MaximumObservedLag} exceeds {maximumLag}");
        }

        if (unhealthy.Count > 0)
            return HealthCheckResult.Unhealthy(string.Join("; ", unhealthy), data: data);
        if (degraded.Count > 0)
            return HealthCheckResult.Degraded(string.Join("; ", degraded), data: data);
        return HealthCheckResult.Healthy("All registered Kafka consumers are operational.", data);
    }
}

internal sealed class KafkaNamedConsumerHealthCheck : IHealthCheck
{
    private readonly KafkaHealthRegistry _registry;
    private readonly KafkaHealthCheckOptions _options;
    private readonly string _consumerName;

    public KafkaNamedConsumerHealthCheck(
        KafkaHealthRegistry registry,
        IOptions<KafkaHealthCheckOptions> options,
        string consumerName)
    {
        _registry = registry;
        _options = options.Value;
        _consumerName = consumerName;
    }

    public Task<HealthCheckResult> CheckHealthAsync(
        HealthCheckContext context,
        CancellationToken cancellationToken = default)
    {
        var snapshots = _registry.ConsumerSnapshots
            .Where(snapshot => string.Equals(snapshot.Name, _consumerName, StringComparison.OrdinalIgnoreCase))
            .ToArray();
        return Task.FromResult(snapshots.Length == 0
            ? HealthCheckResult.Unhealthy($"Kafka consumer '{_consumerName}' is not registered or initialized.")
            : KafkaConsumerHealthCheck.Evaluate(snapshots, _options));
    }
}

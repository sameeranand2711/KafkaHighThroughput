using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Options;

namespace KafkaHighThroughput.Hosting.Health;

internal sealed class KafkaProducerHealthCheck : IHealthCheck
{
    private readonly KafkaHealthRegistry _registry;
    private readonly KafkaHealthCheckOptions _options;
    public KafkaProducerHealthCheck(
        KafkaHealthRegistry registry,
        IOptions<KafkaHealthCheckOptions> options)
    {
        _registry = registry;
        _options = options.Value;
    }

    public async Task<HealthCheckResult> CheckHealthAsync(
        HealthCheckContext context,
        CancellationToken cancellationToken = default)
    {
        var passive = Evaluate(_registry.ProducerSnapshots);
        if (passive.Status == HealthStatus.Unhealthy)
            return passive;

        return await EvaluateConnectivityAsync(
            passive,
            _registry.ProducerStates,
            _options,
            cancellationToken).ConfigureAwait(false);
    }

    internal static async Task<HealthCheckResult> EvaluateConnectivityAsync(
        HealthCheckResult passive,
        IEnumerable<KafkaProducerHealthState> states,
        KafkaHealthCheckOptions options,
        CancellationToken cancellationToken)
    {
        var results = await Task.WhenAll(states.Select(async state =>
        {
            var failure = await state.CheckConnectivityAsync(options, cancellationToken).ConfigureAwait(false);
            return (state.Name, Failure: failure);
        })).ConfigureAwait(false);
        var failures = results
            .Where(static result => result.Failure is not null)
            .Select(static result => $"{result.Name}: {result.Failure!.Message}")
            .ToArray();

        return failures.Length == 0
            ? passive
            : HealthCheckResult.Unhealthy(string.Join("; ", failures), data: passive.Data);
    }

    internal static HealthCheckResult Evaluate(IReadOnlyCollection<KafkaProducerHealthSnapshot> snapshots)
    {
        var faulted = snapshots
            .Where(static state => state.FatalException is not null || state.DeliveryException is not null)
            .ToArray();
        var data = snapshots.ToDictionary(
            static state => state.Name,
            static state => (object)(state.FatalException?.Message ?? state.DeliveryException?.Message ?? "healthy"),
            StringComparer.OrdinalIgnoreCase);

        return faulted.Length == 0
            ? HealthCheckResult.Healthy("All registered Kafka producers are operational.", data)
            : HealthCheckResult.Unhealthy(
                $"{faulted.Length} Kafka producer(s) reported a fatal fault.",
                faulted[0].FatalException ?? faulted[0].DeliveryException,
                data);
    }
}

internal sealed class KafkaNamedProducerHealthCheck : IHealthCheck
{
    private readonly KafkaHealthRegistry _registry;
    private readonly string _producerName;
    private readonly KafkaHealthCheckOptions _options;

    public KafkaNamedProducerHealthCheck(
        KafkaHealthRegistry registry,
        IOptions<KafkaHealthCheckOptions> options,
        string producerName)
    {
        _registry = registry;
        _options = options.Value;
        _producerName = producerName;
    }

    public async Task<HealthCheckResult> CheckHealthAsync(
        HealthCheckContext context,
        CancellationToken cancellationToken = default)
    {
        var snapshots = _registry.ProducerSnapshots
            .Where(snapshot => string.Equals(snapshot.Name, _producerName, StringComparison.OrdinalIgnoreCase))
            .ToArray();
        if (snapshots.Length == 0)
            return HealthCheckResult.Unhealthy($"Kafka producer '{_producerName}' is not registered or initialized.");

        var passive = KafkaProducerHealthCheck.Evaluate(snapshots);
        var states = _registry.ProducerStates.Where(state =>
            string.Equals(state.Name, _producerName, StringComparison.OrdinalIgnoreCase));
        return await KafkaProducerHealthCheck.EvaluateConnectivityAsync(
            passive, states, _options, cancellationToken).ConfigureAwait(false);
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

    public async Task<HealthCheckResult> CheckHealthAsync(
        HealthCheckContext context,
        CancellationToken cancellationToken = default)
    {
        var passive = Evaluate(_registry.ConsumerSnapshots, _options);
        if (passive.Status == HealthStatus.Unhealthy)
            return passive;

        var results = await Task.WhenAll(_registry.ConsumerStates.Select(async state =>
        {
            var failure = await state.CheckConnectivityAsync(_options, cancellationToken).ConfigureAwait(false);
            return (state.Name, Failure: failure);
        })).ConfigureAwait(false);
        var failures = results
            .Where(static result => result.Failure is not null)
            .Select(static result => $"{result.Name}: {result.Failure!.Message}")
            .ToArray();

        return failures.Length == 0
            ? passive
            : HealthCheckResult.Unhealthy(string.Join("; ", failures), data: passive.Data);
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

            if (!state.Running)
                unhealthy.Add($"{state.Name}: worker is not running");
            else if (state.FatalException is not null)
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

    public async Task<HealthCheckResult> CheckHealthAsync(
        HealthCheckContext context,
        CancellationToken cancellationToken = default)
    {
        var snapshots = _registry.ConsumerSnapshots
            .Where(snapshot => string.Equals(snapshot.Name, _consumerName, StringComparison.OrdinalIgnoreCase))
            .ToArray();
        if (snapshots.Length == 0)
            return HealthCheckResult.Unhealthy($"Kafka consumer '{_consumerName}' is not registered or initialized.");

        var passive = KafkaConsumerHealthCheck.Evaluate(snapshots, _options);
        var state = _registry.ConsumerStates.Single(item =>
            string.Equals(item.Name, _consumerName, StringComparison.OrdinalIgnoreCase));
        var failure = await state.CheckConnectivityAsync(_options, cancellationToken).ConfigureAwait(false);
        return failure is null
            ? passive
            : HealthCheckResult.Unhealthy($"{state.Name}: {failure.Message}", data: passive.Data);
    }
}

using KafkaHighThroughput.Hosting.Health;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using System.Globalization;
using System.Text;

namespace KafkaHighThroughput.Hosting.Extensions;

/// <summary>Registers health checks for Kafka producers and consumers.</summary>
public static class KafkaHealthCheckExtensions
{
    /// <summary>
    /// Adds the standard health-check service plus aggregate producer and consumer checks. Map them using the ASP.NET Core
    /// health-check middleware; the checks are named <c>kafka_producers</c> and
    /// <c>kafka_consumers</c> and tagged <c>kafka</c> and <c>ready</c>.
    /// </summary>
    public static IServiceCollection AddKafkaHighThroughputHealthChecks(
        this IServiceCollection services,
        Action<KafkaHealthCheckOptions>? configure = null)
    {
        services.AddHealthChecks();
        services.TryAddSingleton<KafkaHealthRegistry>();
        services.TryAddSingleton<KafkaProducerHealthCheck>();
        services.TryAddSingleton<KafkaConsumerHealthCheck>();
        var optionsBuilder = services.AddOptions<KafkaHealthCheckOptions>();
        if (configure is not null)
            optionsBuilder.Configure(configure);
        optionsBuilder
            .Validate(static options => options.KafkaRequestTimeout > TimeSpan.Zero,
                "KafkaRequestTimeout must be greater than zero.")
            .Validate(static options => options.ConnectivityCacheDuration >= TimeSpan.Zero,
                "ConnectivityCacheDuration must not be negative.")
            .Validate(static options => options.MaximumPollAge > TimeSpan.Zero,
                "MaximumPollAge must be greater than zero.")
            .Validate(static options => options.MaximumHealthyLag is null or >= 0,
                "MaximumHealthyLag must not be negative.");

        services.Configure<HealthCheckServiceOptions>(options =>
        {
            AddRegistrationIfMissing(
                options,
                "kafka_producers",
                static provider => provider.GetRequiredService<KafkaProducerHealthCheck>());
            AddRegistrationIfMissing(
                options,
                "kafka_consumers",
                static provider => provider.GetRequiredService<KafkaConsumerHealthCheck>());
        });
        return services;
    }

    /// <summary>
    /// Adds an individually addressable readiness check for one logical producer while
    /// retaining the aggregate Kafka checks. The default check name is
    /// <c>kafka_producer_{producerName}</c>.
    /// </summary>
    public static IServiceCollection AddKafkaProducerHealthCheck(
        this IServiceCollection services,
        string producerName,
        string? healthCheckName = null)
    {
        ArgumentNullException.ThrowIfNull(services);
        if (string.IsNullOrWhiteSpace(producerName))
            throw new ArgumentException("Producer name must not be blank.", nameof(producerName));

        services.AddKafkaHighThroughputHealthChecks();
        var registrationName = healthCheckName ?? CreateDefaultRegistrationName("kafka_producer", producerName);
        if (string.IsNullOrWhiteSpace(registrationName))
            throw new ArgumentException("Health-check name must not be blank.", nameof(healthCheckName));

        services.Configure<HealthCheckServiceOptions>(options => AddRegistrationIfMissing(
            options,
            registrationName,
            provider => new KafkaNamedProducerHealthCheck(
                provider.GetRequiredService<KafkaHealthRegistry>(),
                provider.GetRequiredService<Microsoft.Extensions.Options.IOptions<KafkaHealthCheckOptions>>(),
                producerName),
            new[] { "kafka", "ready", "producer" }));
        return services;
    }

    /// <summary>
    /// Adds an individually addressable readiness check for one logical consumer while
    /// retaining the aggregate Kafka checks. The default check name is
    /// <c>kafka_consumer_{consumerName}</c>.
    /// </summary>
    public static IServiceCollection AddKafkaConsumerHealthCheck(
        this IServiceCollection services,
        string consumerName,
        string? healthCheckName = null)
    {
        ArgumentNullException.ThrowIfNull(services);
        if (string.IsNullOrWhiteSpace(consumerName))
            throw new ArgumentException("Consumer name must not be blank.", nameof(consumerName));

        services.AddKafkaHighThroughputHealthChecks();
        var registrationName = healthCheckName ?? CreateDefaultRegistrationName("kafka_consumer", consumerName);
        if (string.IsNullOrWhiteSpace(registrationName))
            throw new ArgumentException("Health-check name must not be blank.", nameof(healthCheckName));

        services.Configure<HealthCheckServiceOptions>(options => AddRegistrationIfMissing(
            options,
            registrationName,
            provider => new KafkaNamedConsumerHealthCheck(
                provider.GetRequiredService<KafkaHealthRegistry>(),
                provider.GetRequiredService<Microsoft.Extensions.Options.IOptions<KafkaHealthCheckOptions>>(),
                consumerName),
            new[] { "kafka", "ready", "consumer" }));
        return services;
    }

    private static void AddRegistrationIfMissing(
        HealthCheckServiceOptions options,
        string name,
        Func<IServiceProvider, IHealthCheck> factory,
        IReadOnlyCollection<string>? tags = null)
    {
        if (options.Registrations.Any(registration => string.Equals(registration.Name, name, StringComparison.Ordinal)))
            return;

        options.Registrations.Add(new HealthCheckRegistration(
            name,
            factory,
            HealthStatus.Unhealthy,
            tags ?? new[] { "kafka", "ready" }));
    }

    private static string CreateDefaultRegistrationName(string prefix, string logicalName)
    {
        var builder = new StringBuilder(prefix.Length + logicalName.Length + 1);
        builder.Append(prefix).Append('_');

        foreach (var character in logicalName)
        {
            if (character is >= 'a' and <= 'z' or >= 'A' and <= 'Z' or >= '0' and <= '9' or '-' or '_' or '.')
            {
                builder.Append(character);
            }
            else
            {
                // '~' is URL-safe and is itself encoded by this branch, making the
                // representation reversible: a literal "~002F" cannot collide with
                // the encoding of '/'.
                builder.Append('~')
                    .Append(((int)character).ToString("X4", CultureInfo.InvariantCulture));
            }
        }

        return builder.ToString();
    }
}

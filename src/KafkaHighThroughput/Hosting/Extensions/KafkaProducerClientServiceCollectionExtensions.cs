using KafkaHighThroughput.Hosting.Abstractions;
using KafkaHighThroughput.Hosting.Configuration;
using KafkaHighThroughput.Hosting.Internal;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Options;
using KafkaHighThroughput.Hosting.Health;

namespace KafkaHighThroughput.Hosting.Extensions;

/// <summary>
/// Registers named typed producer clients for generic-host applications.
/// </summary>
public static class KafkaProducerClientServiceCollectionExtensions
{
    /// <summary>
    /// Registers shared producer configuration, validation, health state, and client
    /// initialization infrastructure. Call once before registering typed clients.
    /// </summary>
    public static IServiceCollection AddKafkaProducerClients(
        this IServiceCollection services,
        IConfiguration configuration,
        string configSectionName = KafkaProducerClientsOptions.SectionName)
    {
        services.AddOptions<KafkaProducerClientsOptions>()
            .Bind(configuration.GetSection(configSectionName))
            .ValidateOnStart();
        services.TryAddEnumerable(ServiceDescriptor.Singleton<
            IValidateOptions<KafkaProducerClientsOptions>, KafkaProducerClientsOptionsValidator>());
        services.TryAddSingleton<KafkaHealthRegistry>();

        services.AddSingleton<AppSettingsKafkaProducerConfigProvider>();
        services.AddSingleton<KafkaProducerClientFactory>();

        // Appsettings is the default; later provider registrations replace it.
        services.AddSingleton<IKafkaProducerConfigProvider>(sp =>
            sp.GetRequiredService<AppSettingsKafkaProducerConfigProvider>());

        return services;
    }

    /// <summary>
    /// Replaces the producer configuration provider with the database-backed provider.
    /// Register <see cref="IKafkaProducerConfigRepository"/> separately.
    /// </summary>
    public static IServiceCollection UseDatabaseProducerConfigProvider(this IServiceCollection services)
    {
        services.AddSingleton<DatabaseKafkaProducerConfigProvider>();
        services.AddSingleton<IKafkaProducerConfigProvider>(sp =>
            sp.GetRequiredService<DatabaseKafkaProducerConfigProvider>());
        return services;
    }

    /// <summary>
    /// Uses database configuration first and falls back to appsettings when a named row is absent.
    /// </summary>
    public static IServiceCollection UseCompositeProducerConfigProvider(this IServiceCollection services)
    {
        services.AddSingleton<DatabaseKafkaProducerConfigProvider>();
        services.AddSingleton<IKafkaProducerConfigProvider, CompositeKafkaProducerConfigProvider>();
        return services;
    }

    /// <summary>
    /// Registers one typed producer client as a singleton and adds its startup initializer.
    /// Settings are resolved by <see cref="IKafkaProducerClient{TKey,TValue}.ProducerName"/>.
    /// The supplied base class safely waits when the client is used before initialization finishes.
    /// </summary>
    /// <example>
    /// <code>
    /// services.AddKafkaProducerClient&lt;OrdersProducerClient, string, string&gt;();
    /// services.AddKafkaProducerClient&lt;AnalyticsProducerClient, string, string&gt;();
    /// </code>
    /// </example>
    public static IServiceCollection AddKafkaProducerClient<TClient, TKey, TValue>(this IServiceCollection services)
        where TClient : class, IKafkaProducerClient<TKey, TValue>
    {
        services.AddSingleton<TClient>();
        services.AddHostedService<Internal.KafkaProducerClientInitializer<TClient, TKey, TValue>>();
        return services;
    }
}

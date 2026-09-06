using KafkaHighThroughput.Producer.Abstractions;
using KafkaHighThroughput.Producer.Configuration;
using KafkaHighThroughput.Producer.Internal;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using KafkaHighThroughput.Hosting.Health;
using KafkaHighThroughput.Serialization;

namespace KafkaHighThroughput.Extensions;

/// <summary>
/// Lower-level producer registrations for applications that already have
/// <see cref="KafkaProducerSettings"/>. Hosted applications should normally use typed clients.
/// </summary>
public static class ProducerServiceCollectionExtensions
{
    /// <summary>Name used internally when the unnamed <see cref="AddKafkaProducer{TKey,TValue}(IServiceCollection,KafkaProducerSettings)"/> overload is called.</summary>
    public const string DefaultProducerName = "default";

    /// <summary>
    /// Registers the default producer and exposes it through both direct injection and
    /// <see cref="IKafkaProducerProvider"/> under <see cref="DefaultProducerName"/>.
    /// </summary>
    public static IServiceCollection AddKafkaProducer<TKey, TValue>(
        this IServiceCollection services, KafkaProducerSettings settings)
    {
        services.AddKafkaProducer<TKey, TValue>(DefaultProducerName, settings);

        // Preserve direct, unkeyed resolution for the default producer.
        services.AddSingleton(sp =>
            sp.GetRequiredKeyedService<IKafkaProducer<TKey, TValue>>(DefaultProducerName));

        return services;
    }

    /// <summary>
    /// Registers an independently configured named producer for resolution through
    /// <see cref="IKafkaProducerProvider"/>. Names must be unique per application.
    /// </summary>
    public static IServiceCollection AddKafkaProducer<TKey, TValue>(
        this IServiceCollection services, string name, KafkaProducerSettings settings)
    {
        // Shared resolver and health state are registered once across named producers.
        services.TryAddSingleton<IKafkaProducerProvider, KafkaProducerProvider>();
        services.TryAddSingleton<KafkaHealthRegistry>();

        // Metrics are keyed so producers sharing type arguments retain independent counters.
        services.AddKeyedSingleton<IProducerMetrics>(name, (_, _) =>
            settings.EnableMetrics ? new ProducerMetrics(name) : NullProducerMetrics.Instance);

        services.AddKeyedSingleton<IKafkaProducer<TKey, TValue>>(name, (sp, _) =>
            new KafkaProducerDispatcher<TKey, TValue>(
                settings,
                sp.GetRequiredKeyedService<IProducerMetrics>(name),
                sp.GetRequiredService<Microsoft.Extensions.Logging.ILoggerFactory>(),
                name,
                sp.GetService<IProducerDeliveryFailureSink<TKey, TValue>>(),
                sp.GetRequiredService<KafkaHealthRegistry>().GetProducer(name),
                sp.GetService<IKafkaSerializer<TKey>>(),
                sp.GetService<IKafkaSerializer<TValue>>()));

        return services;
    }
}

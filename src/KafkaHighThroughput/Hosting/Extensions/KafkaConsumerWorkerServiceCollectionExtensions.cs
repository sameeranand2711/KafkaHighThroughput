using KafkaHighThroughput.Consumer.Abstractions;
using KafkaHighThroughput.Consumer.Configuration;
using KafkaHighThroughput.Consumer.Internal;
using KafkaHighThroughput.Hosting.Abstractions;
using KafkaHighThroughput.Hosting.Configuration;
using KafkaHighThroughput.Hosting.Internal;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Options;
using KafkaHighThroughput.Hosting.Health;
using KafkaHighThroughput.Serialization;

namespace KafkaHighThroughput.Hosting.Extensions;

/// <summary>
/// Registers hosted consumer workers or lower-level app-managed batch consumers.
/// </summary>
public static class KafkaConsumerWorkerServiceCollectionExtensions
{
    /// <summary>
    /// Registers shared hosted-consumer configuration, validation, health state, and
    /// worker infrastructure. Call once before registering topic consumers.
    /// </summary>
    /// <param name="onUnhandledWorkerException">
    /// Controls unhandled worker failures. `StopHost` is the safe default and changes the
    /// host-wide background-service exception behavior; `LogOnly` stops only the failed worker,
    /// which readiness then reports as unhealthy.
    /// </param>
    /// <param name="services">The service collection.</param>
    /// <param name="configuration">The application configuration.</param>
    /// <param name="configSectionName">The section containing consumer worker options.</param>
    public static IServiceCollection AddKafkaConsumerWorkers(
        this IServiceCollection services,
        IConfiguration configuration,
        string configSectionName = KafkaConsumerWorkersOptions.SectionName,
        KafkaWorkerExceptionBehavior onUnhandledWorkerException = KafkaWorkerExceptionBehavior.StopHost)
    {
        services.AddOptions<KafkaConsumerWorkersOptions>()
            .Bind(configuration.GetSection(configSectionName))
            .ValidateOnStart();
        services.TryAddEnumerable(ServiceDescriptor.Singleton<
            IValidateOptions<KafkaConsumerWorkersOptions>, KafkaConsumerWorkersOptionsValidator>());
        services.AddSingleton(new KafkaWorkerFailureOptions(onUnhandledWorkerException));
        services.TryAddSingleton<KafkaHealthRegistry>();

        services.AddSingleton<AppSettingsKafkaConsumerConfigProvider>();
        services.AddSingleton<KafkaConsumerWorkerFactory>();

        // Appsettings is the default; later provider registrations replace it.
        services.AddSingleton<IKafkaConsumerConfigProvider>(sp =>
            sp.GetRequiredService<AppSettingsKafkaConsumerConfigProvider>());

        // The safe default stops the host; explicit LogOnly leaves the worker unhealthy.
        if (onUnhandledWorkerException == KafkaWorkerExceptionBehavior.StopHost)
        {
            services.Configure<HostOptions>(options =>
                options.BackgroundServiceExceptionBehavior = BackgroundServiceExceptionBehavior.StopHost);
        }

        return services;
    }

    /// <summary>
    /// Adds non-blocking committed consumer-group lag monitoring. A separate Kafka admin
    /// client samples active assignments without delaying polling or message processing.
    /// </summary>
    /// <param name="services">The service collection.</param>
    /// <param name="interval">Time between samples. Defaults to 10 seconds.</param>
    /// <param name="requestTimeout">Maximum duration of each Kafka admin request. Defaults to 3 seconds.</param>
    public static IServiceCollection AddKafkaConsumerLagMonitoring(
        this IServiceCollection services,
        TimeSpan? interval = null,
        TimeSpan? requestTimeout = null)
    {
        ArgumentNullException.ThrowIfNull(services);

        var effectiveInterval = interval ?? TimeSpan.FromSeconds(10);
        var effectiveRequestTimeout = requestTimeout ?? TimeSpan.FromSeconds(3);
        if (effectiveInterval <= TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(interval), "The lag monitoring interval must be positive.");
        if (effectiveRequestTimeout <= TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(requestTimeout), "The lag monitoring request timeout must be positive.");

        // Keep repeated calls idempotent and preserve the settings from the first call.
        if (services.Any(static descriptor => descriptor.ServiceType == typeof(ConsumerLagMonitor)))
            return services;

        services.AddSingleton(new ConsumerLagMonitorSettings(effectiveInterval, effectiveRequestTimeout));
        services.TryAddSingleton<IConsumerLagClientFactory, KafkaConsumerLagClientFactory>();
        services.AddSingleton<ConsumerLagMonitor>();
        services.AddSingleton<IConsumerLagRegistrationSink>(provider =>
            provider.GetRequiredService<ConsumerLagMonitor>());
        services.AddSingleton<IHostedService>(provider =>
            provider.GetRequiredService<ConsumerLagMonitor>());
        return services;
    }

    /// <summary>
    /// Replaces the consumer configuration provider with the database-backed provider.
    /// Register <see cref="IKafkaConsumerConfigRepository"/> separately.
    /// </summary>
    public static IServiceCollection UseDatabaseConfigProvider(this IServiceCollection services)
    {
        services.AddSingleton<DatabaseKafkaConsumerConfigProvider>();
        services.AddSingleton<IKafkaConsumerConfigProvider>(sp =>
            sp.GetRequiredService<DatabaseKafkaConsumerConfigProvider>());
        return services;
    }

    /// <summary>
    /// Uses database configuration first and falls back to appsettings when a named row is absent.
    /// </summary>
    public static IServiceCollection UseCompositeConfigProvider(this IServiceCollection services)
    {
        services.AddSingleton<DatabaseKafkaConsumerConfigProvider>();
        services.AddSingleton<IKafkaConsumerConfigProvider, CompositeKafkaConsumerConfigProvider>();
        return services;
    }

    /// <summary>
    /// Registers one typed consumer as a hosted worker. Settings are resolved by
    /// <see cref="IKafkaTopicConsumer{TKey,TValue}.ConsumerName"/> at startup. The
    /// consumer type is scoped; its `Scope` property determines per-message or per-worker activation.
    /// </summary>
    /// <example>
    /// <code>
    /// services.AddKafkaTopicConsumer&lt;OrdersConsumer, string, string&gt;();
    /// services.AddKafkaTopicConsumer&lt;PaymentsConsumer, string, string&gt;();
    /// </code>
    /// </example>
    public static IServiceCollection AddKafkaTopicConsumer<TConsumer, TKey, TValue>(this IServiceCollection services)
        where TConsumer : class, IKafkaTopicConsumer<TKey, TValue>
    {
        services.AddScoped<TConsumer>();
        services.AddHostedService<Internal.KafkaConsumerHostedService<TConsumer, TKey, TValue>>();
        return services;
    }

    /// <summary>
    /// Registers an app-managed batch consumer from known settings. Pipeline services may
    /// be replaced through normal DI registration order; offset commits remain internally
    /// confined to the consumer owner.
    /// </summary>
    public static IServiceCollection AddKafkaBatchConsumer<TKey, TValue>(
        this IServiceCollection services,
        KafkaConsumerSettings settings,
        BatchProcessingMode processingMode = BatchProcessingMode.Parallel,
        int retryMaxAttempts = 3,
        TimeSpan? retryInitialDelay = null,
        IDeadLetterHandler<TKey, TValue>? deadLetterHandler = null,
        PoisonMessageBehavior poisonMessageBehavior = PoisonMessageBehavior.StopConsumer,
        TimeSpan? handlerTimeout = null)
    {
        if (poisonMessageBehavior == PoisonMessageBehavior.ContinueAfterDeadLetter &&
            deadLetterHandler is null)
        {
            throw new ArgumentException(
                "ContinueAfterDeadLetter requires an explicitly registered dead-letter handler.",
                nameof(deadLetterHandler));
        }

        services.AddSingleton(settings);
        services.TryAddSingleton<KafkaHealthRegistry>();

        services.AddSingleton<IConsumerMetrics, DiagnosticsConsumerMetrics>();

        services.AddSingleton<IDeadLetterHandler<TKey, TValue>>(
            deadLetterHandler ?? NullDeadLetterHandler<TKey, TValue>.Instance);

        services.AddSingleton<IRetryPolicy<TKey, TValue>>(sp => new ExponentialBackoffRetryPolicy<TKey, TValue>(
            retryMaxAttempts,
            retryInitialDelay ?? TimeSpan.FromMilliseconds(100),
            sp.GetRequiredService<IDeadLetterHandler<TKey, TValue>>(),
            sp.GetRequiredService<IConsumerMetrics>(),
            sp.GetRequiredService<ILoggerFactory>().CreateLogger("KafkaHighThroughput.Consumer.RetryPolicy"),
            poisonMessageBehavior,
            handlerTimeout));

        services.AddSingleton<IBatchAccumulator<TKey, TValue>>(_ =>
            new SizeOrLingerBatchAccumulator<TKey, TValue>(settings.BatchMaxSize, settings.BatchMaxLinger));

        services.AddSingleton<IBatchProcessor<TKey, TValue>>(sp => processingMode switch
        {
            BatchProcessingMode.OrderedByPartition => new OrderedByPartitionBatchProcessor<TKey, TValue>(
                settings.MaxDegreeOfParallelism, sp.GetRequiredService<IRetryPolicy<TKey, TValue>>()),
            _ => new ParallelBatchProcessor<TKey, TValue>(
                settings.MaxDegreeOfParallelism, sp.GetRequiredService<IRetryPolicy<TKey, TValue>>()),
        });

        services.AddSingleton<IKafkaBatchConsumer<TKey, TValue>>(sp => new KafkaBatchConsumerHost<TKey, TValue>(
            settings,
            sp.GetRequiredService<IBatchAccumulator<TKey, TValue>>(),
            sp.GetRequiredService<IBatchProcessor<TKey, TValue>>(),
            sp.GetRequiredService<IConsumerMetrics>(),
            sp.GetRequiredService<ILoggerFactory>(),
            consumerName: "default",
            healthState: sp.GetRequiredService<KafkaHealthRegistry>().GetConsumer("default"),
            keyDeserializer: sp.GetService<IKafkaDeserializer<TKey>>(),
            valueDeserializer: sp.GetService<IKafkaDeserializer<TValue>>()));

        return services;
    }
}

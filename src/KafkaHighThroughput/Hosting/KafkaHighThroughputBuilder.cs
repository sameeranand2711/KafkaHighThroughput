using System.Text.Json;
using KafkaHighThroughput.Hosting.Abstractions;
using KafkaHighThroughput.Hosting.Extensions;
using KafkaHighThroughput.Hosting.Health;
using KafkaHighThroughput.Serialization;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace KafkaHighThroughput.Hosting;

/// <summary>Fluent, additive registration surface for KafkaHighThroughput.</summary>
public sealed class KafkaHighThroughputBuilder
{
    internal KafkaHighThroughputBuilder(IServiceCollection services, IConfiguration configuration)
    {
        Services = services;
        Configuration = configuration;
    }

    /// <summary>The service collection being configured.</summary>
    public IServiceCollection Services { get; }

    /// <summary>The application configuration supplied when the builder was created.</summary>
    public IConfiguration Configuration { get; }

    /// <summary>Adds shared producer-client infrastructure.</summary>
    public KafkaHighThroughputBuilder AddProducerClients(
        string sectionName = KafkaHighThroughput.Hosting.Configuration.KafkaProducerClientsOptions.SectionName)
    {
        Services.AddKafkaProducerClients(Configuration, sectionName);
        return this;
    }

    /// <summary>Adds one typed producer client.</summary>
    public KafkaHighThroughputBuilder AddProducerClient<TClient, TKey, TValue>()
        where TClient : class, IKafkaProducerClient<TKey, TValue>
    {
        Services.AddKafkaProducerClient<TClient, TKey, TValue>();
        return this;
    }

    /// <summary>Adds shared hosted-consumer infrastructure.</summary>
    public KafkaHighThroughputBuilder AddConsumerWorkers(
        string sectionName = KafkaHighThroughput.Hosting.Configuration.KafkaConsumerWorkersOptions.SectionName,
        KafkaWorkerExceptionBehavior exceptionBehavior = KafkaWorkerExceptionBehavior.StopHost)
    {
        Services.AddKafkaConsumerWorkers(Configuration, sectionName, exceptionBehavior);
        return this;
    }

    /// <summary>
    /// Adds committed consumer-group lag monitoring on an independent background client.
    /// Consumer polling and processing never wait for lag queries.
    /// </summary>
    /// <param name="interval">Time between samples. Defaults to 10 seconds.</param>
    /// <param name="requestTimeout">Maximum duration of each Kafka admin request. Defaults to 3 seconds.</param>
    public KafkaHighThroughputBuilder AddConsumerLagMonitoring(
        TimeSpan? interval = null,
        TimeSpan? requestTimeout = null)
    {
        Services.AddKafkaConsumerLagMonitoring(interval, requestTimeout);
        return this;
    }

    /// <summary>Adds one typed hosted topic consumer.</summary>
    public KafkaHighThroughputBuilder AddTopicConsumer<TConsumer, TKey, TValue>()
        where TConsumer : class, IKafkaTopicConsumer<TKey, TValue>
    {
        Services.AddKafkaTopicConsumer<TConsumer, TKey, TValue>();
        return this;
    }

    /// <summary>
    /// Adds an isolated same-cluster consume/process/produce transactional worker.
    /// <paramref name="transactionalId"/> must be stable across restarts and unique among
    /// concurrently running worker instances so Kafka can fence stale instances safely.
    /// </summary>
    /// <param name="transactionalId">A caller-owned stable and replica-unique Kafka transactional ID.</param>
    /// <param name="transactionTimeout">
    /// Maximum Kafka transaction duration. Defaults to 60 seconds and must remain below the
    /// consumer's max-poll interval together with configured batch/retry timing.
    /// </param>
    public KafkaHighThroughputBuilder AddTransactionalTopicConsumer<
        TConsumer,
        TInputKey,
        TInputValue,
        TOutputKey,
        TOutputValue>(
        string transactionalId,
        TimeSpan? transactionTimeout = null)
        where TConsumer : class,
            IKafkaTransactionalTopicConsumer<TInputKey, TInputValue, TOutputKey, TOutputValue>
    {
        if (string.IsNullOrWhiteSpace(transactionalId))
            throw new ArgumentException("A stable, replica-unique transactional ID is required.", nameof(transactionalId));
        if (!string.Equals(transactionalId, transactionalId.Trim(), StringComparison.Ordinal))
            throw new ArgumentException("The transactional ID must not have leading or trailing whitespace.", nameof(transactionalId));
        if (transactionalId.Length > 255)
            throw new ArgumentException("The transactional ID must not exceed 255 characters.", nameof(transactionalId));

        var effectiveTimeout = transactionTimeout ?? TimeSpan.FromSeconds(60);
        if (effectiveTimeout < TimeSpan.FromSeconds(2))
            throw new ArgumentOutOfRangeException(nameof(transactionTimeout), "The transaction timeout must be at least two seconds.");
        if (effectiveTimeout.TotalMilliseconds > int.MaxValue)
        {
            throw new ArgumentOutOfRangeException(
                nameof(transactionTimeout),
                $"The transaction timeout must not exceed {int.MaxValue} milliseconds.");
        }

        if (Services.Any(descriptor =>
                descriptor.ImplementationInstance is Internal.ITransactionalWorkerRegistration existing &&
                string.Equals(existing.TransactionalId, transactionalId, StringComparison.Ordinal)))
        {
            throw new InvalidOperationException(
                $"Transactional ID '{transactionalId}' is already registered in this process. " +
                "Every concurrently running transactional worker needs a unique ID.");
        }
        if (Services.Any(descriptor =>
                descriptor.ServiceType == typeof(Internal.TransactionalWorkerRegistration<TConsumer>)))
        {
            throw new InvalidOperationException(
                $"Transactional consumer type '{typeof(TConsumer).FullName}' is already registered. " +
                "Use one consumer class per logical transactional worker so its registration cannot be ambiguous.");
        }

        var registration = new Internal.TransactionalWorkerRegistration<TConsumer>(transactionalId, effectiveTimeout);
        Services.AddSingleton(registration);
        Services.AddSingleton<Internal.ITransactionalWorkerRegistration>(registration);
        Services.AddScoped<TConsumer>();
        Services.AddSingleton<Internal.TransactionalKafkaSessionFactory>();
        Services.AddSingleton<IHostedService, Internal.KafkaTransactionalConsumerHostedService<
            TConsumer, TInputKey, TInputValue, TOutputKey, TOutputValue>>();
        return this;
    }

    /// <summary>Adds producer and consumer health checks.</summary>
    public KafkaHighThroughputBuilder AddHealthChecks(Action<KafkaHealthCheckOptions>? configure = null)
    {
        Services.AddKafkaHighThroughputHealthChecks(configure);
        return this;
    }

    /// <summary>Registers one System.Text.Json serializer/deserializer pair for <typeparamref name="T"/>.</summary>
    public KafkaHighThroughputBuilder AddJsonSerialization<T>(JsonSerializerOptions? options = null)
    {
        var codec = new SystemTextJsonKafkaSerializer<T>(options);
        Services.AddSingleton<IKafkaSerializer<T>>(codec);
        Services.AddSingleton<IKafkaDeserializer<T>>(codec);
        return this;
    }
}

/// <summary>Entry point for fluent KafkaHighThroughput registration.</summary>
public static class KafkaHighThroughputBuilderExtensions
{
    /// <summary>Creates a fluent builder over the existing service collection and configuration.</summary>
    public static KafkaHighThroughputBuilder AddKafkaHighThroughput(
        this IServiceCollection services,
        IConfiguration configuration)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configuration);
        return new KafkaHighThroughputBuilder(services, configuration);
    }
}

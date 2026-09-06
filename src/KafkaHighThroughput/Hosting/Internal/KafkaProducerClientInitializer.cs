using KafkaHighThroughput.Hosting.Abstractions;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using KafkaHighThroughput.Diagnostics;
using KafkaHighThroughput.Producer.Abstractions;
using KafkaHighThroughput.Serialization;

namespace KafkaHighThroughput.Hosting.Internal;

/// <summary>
/// Initializes one producer-client singleton during host startup. The client owns the
/// initialized producer and disposes it with the application container.
/// </summary>
internal sealed class KafkaProducerClientInitializer<TClient, TKey, TValue> : IHostedService
    where TClient : class, IKafkaProducerClient<TKey, TValue>
{
    private readonly IServiceProvider _serviceProvider;
    private readonly ILogger<KafkaProducerClientInitializer<TClient, TKey, TValue>> _logger;

    public KafkaProducerClientInitializer(
        IServiceProvider serviceProvider,
        ILogger<KafkaProducerClientInitializer<TClient, TKey, TValue>> logger)
    {
        _serviceProvider = serviceProvider;
        _logger = logger;
    }

    public async Task StartAsync(CancellationToken cancellationToken)
    {
        // Registration guarantees that this is the application client singleton.
        var client = _serviceProvider.GetRequiredService<TClient>();
        var producerName = client.ProducerName;

        _logger.LogInformation(KafkaLogEvents.ProducerStarting, "Initializing Kafka producer client '{ProducerName}'", producerName);

        var configProvider = _serviceProvider.GetRequiredService<IKafkaProducerConfigProvider>();
        var settings = await configProvider.GetSettingsAsync(producerName, cancellationToken);

        var factory = _serviceProvider.GetRequiredService<KafkaProducerClientFactory>();
        var failureSink = _serviceProvider.GetService<IProducerDeliveryFailureSink<TKey, TValue>>();
        var keySerializer = _serviceProvider.GetService<IKafkaSerializer<TKey>>();
        var valueSerializer = _serviceProvider.GetService<IKafkaSerializer<TValue>>();
        var producer = factory.Create(settings, producerName, failureSink, keySerializer, valueSerializer);

        client.OnInitialized(producer);

        _logger.LogInformation(KafkaLogEvents.ProducerStarted, "Kafka producer client '{ProducerName}' initialized", producerName);
    }

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
}

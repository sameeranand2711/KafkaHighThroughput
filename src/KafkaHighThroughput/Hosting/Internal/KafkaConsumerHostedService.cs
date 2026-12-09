using Confluent.Kafka;
using KafkaHighThroughput.Consumer.Abstractions;
using KafkaHighThroughput.Hosting.Abstractions;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using KafkaHighThroughput.Diagnostics;
using KafkaHighThroughput.Hosting.Health;
using KafkaHighThroughput.Serialization;

namespace KafkaHighThroughput.Hosting.Internal;

/// <summary>
/// Runs one typed consumer for the host lifetime. Configuration is resolved asynchronously
/// at startup; unhandled failures are logged and optionally rethrown according to worker policy.
/// </summary>
internal sealed class KafkaConsumerHostedService<TConsumer, TKey, TValue> : BackgroundService
    where TConsumer : IKafkaTopicConsumer<TKey, TValue>
{
    private readonly IServiceProvider _rootServiceProvider;
    private readonly ILogger<KafkaConsumerHostedService<TConsumer, TKey, TValue>> _logger;
    private readonly KafkaWorkerFailureOptions _failureOptions;

    public KafkaConsumerHostedService(
        IServiceProvider rootServiceProvider,
        ILogger<KafkaConsumerHostedService<TConsumer, TKey, TValue>> logger,
        KafkaWorkerFailureOptions failureOptions)
    {
        _rootServiceProvider = rootServiceProvider;
        _logger = logger;
        _failureOptions = failureOptions;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        // This scope owns worker services and is the parent of optional per-message scopes.
        var scope = _rootServiceProvider.CreateScope();
        var processingCompletion = Task.CompletedTask;
        KafkaConsumerHealthState? healthState = null;
        var consumerName = typeof(TConsumer).Name;

        try
        {
            var topicConsumer = scope.ServiceProvider.GetRequiredService<TConsumer>();
            consumerName = topicConsumer.ConsumerName;
            var concurrencyScope = topicConsumer.Scope;
            healthState = scope.ServiceProvider
                .GetRequiredService<KafkaHealthRegistry>()
                .GetConsumer(consumerName);
            healthState.MarkStarted();

            _logger.LogInformation(
                KafkaLogEvents.ConsumerStarting,
                "Starting Kafka consumer worker '{ConsumerName}' (concurrency scope: {ConcurrencyScope})",
                consumerName, concurrencyScope);

            var configProvider = scope.ServiceProvider.GetRequiredService<IKafkaConsumerConfigProvider>();
            var configuration = await configProvider.GetSettingsAsync(consumerName, stoppingToken);

            // Runtime configuration is resolved before constructing this worker's pipeline.
            var factory = scope.ServiceProvider.GetRequiredService<KafkaConsumerWorkerFactory>();
            var deadLetterHandler = scope.ServiceProvider.GetService<IDeadLetterHandler<TKey, TValue>>();
            var keyDeserializer = scope.ServiceProvider.GetService<IKafkaDeserializer<TKey>>();
            var valueDeserializer = scope.ServiceProvider.GetService<IKafkaDeserializer<TValue>>();
            var consumer = factory.Create(
                configuration,
                consumerName,
                deadLetterHandler,
                healthState,
                keyDeserializer,
                valueDeserializer);

            try
            {
                var messageHandler = BuildMessageHandler(scope.ServiceProvider, topicConsumer, concurrencyScope);
                await consumer.RunAsync(messageHandler, stoppingToken);
            }
            finally
            {
                await consumer.DisposeAsync();
                processingCompletion = consumer.ProcessingCompletion;
            }

            _logger.LogInformation(KafkaLogEvents.ConsumerStopped, "Kafka consumer worker '{ConsumerName}' stopped cleanly", consumerName);
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            _logger.LogInformation(KafkaLogEvents.ConsumerStopped, "Kafka consumer worker '{ConsumerName}' stopped due to shutdown", consumerName);
        }
        catch (Exception ex)
        {
            // Rethrow only when the caller explicitly selected host-wide failure.
            healthState?.MarkFatal(ex);
            _logger.LogCritical(KafkaLogEvents.ConsumerFatal, ex, "Kafka consumer worker '{ConsumerName}' terminated unexpectedly", consumerName);
            if (_failureOptions.Behavior == Extensions.KafkaWorkerExceptionBehavior.StopHost)
                throw;
        }
        finally
        {
            healthState?.MarkStopped();
            if (processingCompletion.IsCompleted)
            {
                scope.Dispose();
            }
            else
            {
                _ = DisposeScopeAfterProcessingAsync(processingCompletion, scope);
            }
        }
    }

    private static async Task DisposeScopeAfterProcessingAsync(Task processing, IServiceScope scope)
    {
        try
        {
            await processing.ConfigureAwait(false);
        }
        catch
        {
            // The batch host observes the escaped task's exception. This continuation
            // exists only to keep scoped dependencies alive until execution stops.
        }
        finally
        {
            scope.Dispose();
        }
    }

    /// <summary>
    /// Builds a handler that either reuses the worker instance or creates and disposes
    /// one child scope per message.
    /// </summary>
    private static Func<ConsumeResult<TKey, TValue>, CancellationToken, Task> BuildMessageHandler(
        IServiceProvider workerServiceProvider,
        TConsumer workerLifetimeInstance,
        ConsumerConcurrencyScope concurrencyScope)
    {
        if (concurrencyScope == ConsumerConcurrencyScope.PerWorker)
            return workerLifetimeInstance.HandleAsync;

        return async (message, cancellationToken) =>
        {
            using var messageScope = workerServiceProvider.CreateScope();
            var perMessageConsumer = messageScope.ServiceProvider.GetRequiredService<TConsumer>();
            await perMessageConsumer.HandleAsync(message, cancellationToken);
        };
    }

    public override async Task StopAsync(CancellationToken cancellationToken)
    {
        _logger.LogInformation(KafkaLogEvents.ConsumerStopped, "Stopping Kafka consumer worker");
        await base.StopAsync(cancellationToken);
    }
}

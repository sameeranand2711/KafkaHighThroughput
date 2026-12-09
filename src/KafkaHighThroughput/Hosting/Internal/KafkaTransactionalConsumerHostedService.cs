using System.Diagnostics;
using Confluent.Kafka;
using KafkaHighThroughput.Consumer.Abstractions;
using KafkaHighThroughput.Diagnostics;
using KafkaHighThroughput.Hosting.Abstractions;
using KafkaHighThroughput.Hosting.Health;
using KafkaHighThroughput.Serialization;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace KafkaHighThroughput.Hosting.Internal;

internal sealed class KafkaTransactionalConsumerHostedService<
    TConsumer,
    TInputKey,
    TInputValue,
    TOutputKey,
    TOutputValue> : BackgroundService
    where TConsumer : class,
        IKafkaTransactionalTopicConsumer<TInputKey, TInputValue, TOutputKey, TOutputValue>
{
    private readonly IServiceProvider _rootServiceProvider;
    private readonly TransactionalWorkerRegistration<TConsumer> _registration;
    private readonly TransactionalKafkaSessionFactory _sessionFactory;
    private readonly KafkaWorkerFailureOptions _failureOptions;
    private readonly ILogger<KafkaTransactionalConsumerHostedService<
        TConsumer, TInputKey, TInputValue, TOutputKey, TOutputValue>> _logger;

    public KafkaTransactionalConsumerHostedService(
        IServiceProvider rootServiceProvider,
        TransactionalWorkerRegistration<TConsumer> registration,
        TransactionalKafkaSessionFactory sessionFactory,
        KafkaWorkerFailureOptions failureOptions,
        ILogger<KafkaTransactionalConsumerHostedService<
            TConsumer, TInputKey, TInputValue, TOutputKey, TOutputValue>> logger)
    {
        _rootServiceProvider = rootServiceProvider;
        _registration = registration;
        _sessionFactory = sessionFactory;
        _failureOptions = failureOptions;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        // BackgroundService.StartAsync invokes ExecuteAsync synchronously until its first
        // incomplete await. Yield before the native initialization and consume loop so a
        // healthy Kafka worker can never hold up the host startup path.
        await Task.Yield();

        using var workerScope = _rootServiceProvider.CreateScope();
        var workerInstance = workerScope.ServiceProvider.GetRequiredService<TConsumer>();
        var consumerName = workerInstance.ConsumerName;
        var healthState = workerScope.ServiceProvider
            .GetRequiredService<KafkaHealthRegistry>()
            .GetConsumer(consumerName);
        healthState.MarkStarted();

        try
        {
            var configProvider = workerScope.ServiceProvider.GetRequiredService<IKafkaConsumerConfigProvider>();
            var configuration = await configProvider.GetSettingsAsync(consumerName, stoppingToken);
            healthState.Configure(configuration.Settings.ConsumerConfig, configuration.Settings.Topics);
            TransactionalWorkerValidator.Validate<TConsumer, TInputKey, TInputValue, TOutputKey, TOutputValue>(
                configuration,
                _registration,
                workerScope.ServiceProvider.GetService<IKafkaDeserializer<TInputKey>>(),
                workerScope.ServiceProvider.GetService<IKafkaDeserializer<TInputValue>>(),
                workerScope.ServiceProvider.GetService<IKafkaSerializer<TOutputKey>>(),
                workerScope.ServiceProvider.GetService<IKafkaSerializer<TOutputValue>>());

            using var session = _sessionFactory.Create(
                configuration.Settings.ConsumerConfig,
                _registration.TransactionalId,
                _registration.TransactionTimeout,
                healthState,
                workerScope.ServiceProvider.GetService<IKafkaDeserializer<TInputKey>>(),
                workerScope.ServiceProvider.GetService<IKafkaDeserializer<TInputValue>>(),
                workerScope.ServiceProvider.GetService<IKafkaSerializer<TOutputKey>>(),
                workerScope.ServiceProvider.GetService<IKafkaSerializer<TOutputValue>>());

            _logger.LogInformation(
                KafkaLogEvents.ConsumerStarting,
                "Starting transactional Kafka worker '{ConsumerName}' with transactional ID '{TransactionalId}'",
                consumerName,
                _registration.TransactionalId);

            session.Subscribe(configuration.Settings.Topics);
            InitTransactions(session, _registration.TransactionTimeout, stoppingToken);

            var executor = new TransactionalBatchExecutor<TInputKey, TInputValue, TOutputKey, TOutputValue>(
                session,
                _registration.TransactionTimeout,
                configuration.RetryMaxAttempts,
                configuration.RetryInitialDelay,
                configuration.PoisonMessageBehavior,
                configuration.ProcessingMode,
                configuration.Settings.MaxDegreeOfParallelism,
                abortOnCancellation: configuration.Settings.ShutdownMode == ConsumerShutdownMode.Graceful,
                handlerTimeout: configuration.HandlerTimeout);

            var handler = BuildHandler();
            var deadLetterHandler = BuildDeadLetterHandler();
            try
            {
                await RunLoopAsync(session, configuration, executor, handler, deadLetterHandler, healthState, stoppingToken);
            }
            finally
            {
                if (configuration.Settings.ShutdownMode == ConsumerShutdownMode.Graceful)
                    session.Close();
            }

            _logger.LogInformation(
                KafkaLogEvents.ConsumerStopped,
                "Transactional Kafka worker '{ConsumerName}' stopped cleanly",
                consumerName);
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            _logger.LogInformation(
                KafkaLogEvents.ConsumerStopped,
                "Transactional Kafka worker '{ConsumerName}' stopped due to shutdown",
                consumerName);
        }
        catch (Exception ex)
        {
            healthState.MarkFatal(ex);
            _logger.LogCritical(
                KafkaLogEvents.ConsumerFatal,
                ex,
                "Transactional Kafka worker '{ConsumerName}' terminated; uncommitted input will replay",
                consumerName);
            if (_failureOptions.Behavior == Extensions.KafkaWorkerExceptionBehavior.StopHost)
                throw;
        }
        finally
        {
            healthState.MarkStopped();
        }
    }

    private async Task RunLoopAsync(
        ITransactionalKafkaSession<TInputKey, TInputValue, TOutputKey, TOutputValue> session,
        KafkaConsumerWorkerConfiguration configuration,
        TransactionalBatchExecutor<TInputKey, TInputValue, TOutputKey, TOutputValue> executor,
        Func<ConsumeResult<TInputKey, TInputValue>, IKafkaTransactionContext<TOutputKey, TOutputValue>, CancellationToken, Task> handler,
        Func<ConsumeResult<TInputKey, TInputValue>, Exception, IKafkaTransactionContext<TOutputKey, TOutputValue>, CancellationToken, Task> deadLetterHandler,
        KafkaConsumerHealthState healthState,
        CancellationToken stoppingToken)
    {
        var settings = configuration.Settings;
        var batch = new List<ConsumeResult<TInputKey, TInputValue>>(settings.BatchMaxSize);

        while (!stoppingToken.IsCancellationRequested)
        {
            batch.Clear();
            var first = session.Consume(settings.PollTimeout);
            healthState.MarkPoll();
            if (first is null || first.IsPartitionEOF)
                continue;

            var generation = session.AssignmentGeneration;
            batch.Add(first);
            var linger = Stopwatch.StartNew();

            while (batch.Count < settings.BatchMaxSize && linger.Elapsed < settings.BatchMaxLinger)
            {
                stoppingToken.ThrowIfCancellationRequested();
                var remaining = settings.BatchMaxLinger - linger.Elapsed;
                var next = session.Consume(remaining < settings.PollTimeout ? remaining : settings.PollTimeout);
                healthState.MarkPoll();
                if (session.AssignmentGeneration != generation)
                {
                    throw new TransactionalRebalanceException(
                        "Partition assignment changed while a transactional batch was being collected; " +
                        "the worker stopped without committing so the batch can replay under the new owner.");
                }
                if (next is not null && !next.IsPartitionEOF)
                    batch.Add(next);
            }

            stoppingToken.ThrowIfCancellationRequested();
            await executor.ExecuteAsync(batch, handler, deadLetterHandler, stoppingToken);
        }
    }

    private Func<ConsumeResult<TInputKey, TInputValue>, IKafkaTransactionContext<TOutputKey, TOutputValue>, CancellationToken, Task>
        BuildHandler() => async (message, transaction, cancellationToken) =>
        {
            using var scope = _rootServiceProvider.CreateScope();
            var consumer = scope.ServiceProvider.GetRequiredService<TConsumer>();
            await consumer.HandleAsync(message, transaction, cancellationToken);
        };

    private Func<ConsumeResult<TInputKey, TInputValue>, Exception, IKafkaTransactionContext<TOutputKey, TOutputValue>, CancellationToken, Task>
        BuildDeadLetterHandler() => async (message, exception, transaction, cancellationToken) =>
        {
            using var scope = _rootServiceProvider.CreateScope();
            var consumer = scope.ServiceProvider.GetRequiredService<TConsumer>();
            await consumer.HandleDeadLetterAsync(message, exception, transaction, cancellationToken);
        };

    private static void InitTransactions(
        ITransactionalKafkaSession<TInputKey, TInputValue, TOutputKey, TOutputValue> session,
        TimeSpan transactionTimeout,
        CancellationToken cancellationToken)
    {
        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();
            try
            {
                session.InitTransactions(transactionTimeout);
                return;
            }
            catch (KafkaRetriableException)
            {
                cancellationToken.WaitHandle.WaitOne(TimeSpan.FromMilliseconds(100));
            }
        }
    }
}

internal static class TransactionalWorkerValidator
{
    public static void Validate<TConsumer, TInputKey, TInputValue, TOutputKey, TOutputValue>(
        KafkaConsumerWorkerConfiguration configuration,
        TransactionalWorkerRegistration<TConsumer> registration,
        IKafkaDeserializer<TInputKey>? keyDeserializer,
        IKafkaDeserializer<TInputValue>? valueDeserializer,
        IKafkaSerializer<TOutputKey>? keySerializer,
        IKafkaSerializer<TOutputValue>? valueSerializer)
    {
        var settings = configuration.Settings;
        var consumerConfig = settings.ConsumerConfig;
        if (consumerConfig.EnableAutoCommit != false)
            throw new InvalidOperationException("Transactional consumers require EnableAutoCommit=false; offsets are committed by the transaction producer.");
        if (string.IsNullOrWhiteSpace(consumerConfig.BootstrapServers))
            throw new InvalidOperationException("Transactional consumers require input BootstrapServers; output always uses this same cluster.");
        if (string.IsNullOrWhiteSpace(consumerConfig.GroupId))
            throw new InvalidOperationException("Transactional consumers require a consumer GroupId.");
        if (settings.Topics.Count == 0)
            throw new InvalidOperationException("Transactional consumers require at least one input topic.");
        if (configuration.RetryMaxAttempts < 1)
            throw new InvalidOperationException("Transactional RetryMaxAttempts must be at least one.");

        var maxPoll = TimeSpan.FromMilliseconds(consumerConfig.MaxPollIntervalMs ?? 300_000);
        var worstCaseRetryDelay = TimeSpan.Zero;
        for (var attempt = 1; attempt < configuration.RetryMaxAttempts; attempt++)
        {
            worstCaseRetryDelay += TimeSpan.FromMilliseconds(
                Math.Min(configuration.RetryInitialDelay.TotalMilliseconds * Math.Pow(2, attempt - 1), 30_000));
        }
        var maximumPollGap = settings.BatchMaxLinger +
                             TimeSpan.FromTicks(registration.TransactionTimeout.Ticks * configuration.RetryMaxAttempts) +
                             worstCaseRetryDelay +
                             settings.PollTimeout;
        if (maximumPollGap >= maxPoll)
        {
            throw new InvalidOperationException(
                $"Transactional worker timing can occupy {maximumPollGap}, which must be less than " +
                $"MaxPollInterval ({maxPoll}). Reduce BatchMaxLinger, TransactionTimeout, or retries, " +
                "or increase MaxPollIntervalMs.");
        }
        if (configuration.HandlerTimeout is { } handlerTimeout &&
            handlerTimeout >= registration.TransactionTimeout - TimeSpan.FromSeconds(1))
        {
            throw new InvalidOperationException(
                $"HandlerTimeout ({handlerTimeout}) must leave at least one second inside " +
                $"TransactionTimeout ({registration.TransactionTimeout}) for offsets and commit.");
        }

        KafkaCodecSupport.RequireDeserializer(keyDeserializer, "input key");
        KafkaCodecSupport.RequireDeserializer(valueDeserializer, "input value");
        KafkaCodecSupport.RequireSerializer(keySerializer, "output key");
        KafkaCodecSupport.RequireSerializer(valueSerializer, "output value");

        if (configuration.PoisonMessageBehavior == PoisonMessageBehavior.ContinueAfterDeadLetter &&
            !OverridesDeadLetter<TConsumer, TInputKey, TInputValue, TOutputKey, TOutputValue>())
        {
            throw new InvalidOperationException(
                "ContinueAfterDeadLetter requires the transactional handler to override " +
                "HandleDeadLetterAsync and publish the dead-letter record in the same transaction.");
        }
    }

    private static bool OverridesDeadLetter<TConsumer, TInputKey, TInputValue, TOutputKey, TOutputValue>()
    {
        var contract = typeof(IKafkaTransactionalTopicConsumer<TInputKey, TInputValue, TOutputKey, TOutputValue>);
        var method = contract.GetMethod(nameof(IKafkaTransactionalTopicConsumer<
            TInputKey, TInputValue, TOutputKey, TOutputValue>.HandleDeadLetterAsync))!;
        var map = typeof(TConsumer).GetInterfaceMap(contract);
        var index = Array.IndexOf(map.InterfaceMethods, method);
        return index >= 0 && map.TargetMethods[index].DeclaringType != contract;
    }
}

internal sealed class TransactionalRebalanceException : Exception
{
    public TransactionalRebalanceException(string message) : base(message) { }
}

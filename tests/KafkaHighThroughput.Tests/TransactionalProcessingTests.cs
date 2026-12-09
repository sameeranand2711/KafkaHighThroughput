using Confluent.Kafka;
using KafkaHighThroughput.Consumer.Abstractions;
using KafkaHighThroughput.Consumer.Configuration;
using KafkaHighThroughput.Hosting;
using KafkaHighThroughput.Hosting.Abstractions;
using KafkaHighThroughput.Hosting.Extensions;
using KafkaHighThroughput.Hosting.Internal;
using KafkaHighThroughput.Serialization;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace KafkaHighThroughput.Tests;

public sealed class TransactionalProcessingTests
{
    [Fact]
    public void Transactional_retry_rejects_undefined_poison_behavior()
    {
        Assert.Throws<ArgumentOutOfRangeException>(() => Executor(new RecordingSession(), retryMaxAttempts: 1, poisonBehavior: (PoisonMessageBehavior)999));
    }

    [Fact]
    public void Transactional_registration_is_additive_and_identity_is_explicit()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddKafkaBatchConsumer<string, string>(Settings());
        services
            .AddKafkaHighThroughput(new ConfigurationBuilder().Build())
            .AddConsumerWorkers()
            .AddTransactionalTopicConsumer<TransformConsumer, string, string, string, string>(
                "orders-transform-instance-0");

        Assert.Contains(services, descriptor => descriptor.ServiceType == typeof(IKafkaBatchConsumer<string, string>));
        Assert.Contains(services, descriptor =>
            descriptor.ServiceType == typeof(IHostedService) &&
            descriptor.ImplementationType?.Name.StartsWith("KafkaTransactionalConsumerHostedService", StringComparison.Ordinal) == true);
        Assert.Throws<ArgumentException>(() => services
            .AddKafkaHighThroughput(new ConfigurationBuilder().Build())
            .AddTransactionalTopicConsumer<SecondTransformConsumer, string, string, string, string>(" "));
        Assert.Throws<InvalidOperationException>(() => services
            .AddKafkaHighThroughput(new ConfigurationBuilder().Build())
            .AddTransactionalTopicConsumer<SecondTransformConsumer, string, string, string, string>(
                "orders-transform-instance-0"));
        Assert.Throws<InvalidOperationException>(() => services
            .AddKafkaHighThroughput(new ConfigurationBuilder().Build())
            .AddTransactionalTopicConsumer<TransformConsumer, string, string, string, string>(
                "orders-transform-instance-1"));
    }

    [Fact]
    public async Task Transaction_sequence_initializes_once_and_commits_each_batch()
    {
        var session = new RecordingSession();
        session.InitTransactions(TimeSpan.FromSeconds(10));
        var executor = Executor(session, retryMaxAttempts: 1);

        for (var offset = 0; offset < 2; offset++)
        {
            await executor.ExecuteAsync(
                new[] { Message(offset) },
                static (_, transaction, ct) => transaction.ProduceAsync("output", "key", "value", ct),
                static (_, _, _, _) => Task.CompletedTask,
                CancellationToken.None);
        }

        Assert.Equal(
            new[]
            {
                "init", "begin", "produce", "offsets:1", "commit",
                "begin", "produce", "offsets:2", "commit",
            },
            session.Events);
    }

    [Fact]
    public async Task Handler_failure_aborts_and_never_sends_offsets()
    {
        var session = new RecordingSession();
        var executor = Executor(session, retryMaxAttempts: 1);

        await Assert.ThrowsAsync<InvalidOperationException>(() => executor.ExecuteAsync(
            new[] { Message(0) },
            static async (_, transaction, ct) =>
            {
                await transaction.ProduceAsync("output", "key", "hidden", ct);
                throw new InvalidOperationException("handler failed");
            },
            static (_, _, _, _) => Task.CompletedTask,
            CancellationToken.None));

        Assert.Equal(new[] { "begin", "produce", "abort" }, session.Events);
    }

    [Fact]
    public async Task Abortable_transaction_error_aborts_before_replaying_batch()
    {
        var session = new RecordingSession
        {
            SendOffsetsFailures = new Queue<Exception>(new[]
            {
                new KafkaTxnRequiresAbortException(new Error(ErrorCode.Local_State)),
            }),
        };
        var executor = Executor(session, retryMaxAttempts: 2);

        await executor.ExecuteAsync(
            new[] { Message(0) },
            static (_, transaction, ct) => transaction.ProduceAsync("output", "key", "value", ct),
            static (_, _, _, _) => Task.CompletedTask,
            CancellationToken.None);

        Assert.Equal(
            new[] { "begin", "produce", "offsets:1", "abort", "begin", "produce", "offsets:1", "commit" },
            session.Events);
    }

    [Fact]
    public async Task Fenced_error_aborts_and_never_reuses_the_session()
    {
        var session = new RecordingSession
        {
            ProduceFailures = new Queue<Exception>(new[]
            {
                new ProduceException<string, string>(
                    new Error(ErrorCode.ProducerFenced),
                    new DeliveryResult<string, string>()),
            }),
        };
        var executor = Executor(session, retryMaxAttempts: 3);

        await Assert.ThrowsAsync<ProduceException<string, string>>(() => executor.ExecuteAsync(
            new[] { Message(0) },
            static (_, transaction, ct) => transaction.ProduceAsync("output", "key", "value", ct),
            static (_, _, _, _) => Task.CompletedTask,
            CancellationToken.None));

        Assert.Equal(new[] { "begin", "produce", "abort" }, session.Events);
    }

    [Fact]
    public async Task Transactional_dead_letter_is_output_before_offset_commit()
    {
        var session = new RecordingSession();
        var executor = Executor(
            session,
            retryMaxAttempts: 1,
            poisonBehavior: PoisonMessageBehavior.ContinueAfterDeadLetter);

        await executor.ExecuteAsync(
            new[] { Message(7) },
            static (_, _, _) => Task.FromException(new InvalidOperationException("poison")),
            static (_, _, transaction, ct) => transaction.ProduceAsync("dead-letter", "key", "poison", ct),
            CancellationToken.None);

        Assert.Equal(
            new[] { "begin", "abort", "begin", "produce", "offsets:8", "commit" },
            session.Events);
    }

    [Fact]
    public void Offset_calculation_commits_next_contiguous_batch_offset_per_partition()
    {
        var offsets = TransactionalOffsetCalculator.Calculate(new[]
        {
            Message(4, partition: 0),
            Message(2, partition: 1),
            Message(5, partition: 0),
        });

        Assert.Equal(2, offsets.Count);
        Assert.Contains(offsets, offset => offset.TopicPartition == new TopicPartition("input", 0) && offset.Offset == 6);
        Assert.Contains(offsets, offset => offset.TopicPartition == new TopicPartition("input", 1) && offset.Offset == 3);
    }

    [Fact]
    public void Startup_validation_rejects_unsafe_timing_missing_codecs_and_incompatible_poison_policy()
    {
        var registration = new TransactionalWorkerRegistration<CustomTransformConsumer>(
            "custom-instance-0",
            TimeSpan.FromSeconds(60));
        var configuration = Configuration();

        var missingCodec = Assert.Throws<InvalidOperationException>(() =>
            TransactionalWorkerValidator.Validate<CustomTransformConsumer, string, CustomPayload, string, CustomPayload>(
                configuration, registration, null, null, null, null));
        Assert.Contains("deserializer", missingCodec.Message, StringComparison.OrdinalIgnoreCase);

        var codec = new SystemTextJsonKafkaSerializer<CustomPayload>();
        configuration.Settings.ConsumerConfig.EnableAutoCommit = true;
        var autoCommit = Assert.Throws<InvalidOperationException>(() =>
            TransactionalWorkerValidator.Validate<CustomTransformConsumer, string, CustomPayload, string, CustomPayload>(
                configuration, registration, null, codec, null, codec));
        Assert.Contains("EnableAutoCommit=false", autoCommit.Message);

        configuration.Settings.ConsumerConfig.EnableAutoCommit = false;
        configuration.Settings.ConsumerConfig.MaxPollIntervalMs = 30_000;
        var timing = Assert.Throws<InvalidOperationException>(() =>
            TransactionalWorkerValidator.Validate<CustomTransformConsumer, string, CustomPayload, string, CustomPayload>(
                configuration, registration, null, codec, null, codec));
        Assert.Contains("MaxPollInterval", timing.Message);

        configuration.Settings.ConsumerConfig.MaxPollIntervalMs = 300_000;
        configuration = new KafkaConsumerWorkerConfiguration
        {
            Settings = configuration.Settings,
            RetryMaxAttempts = 1,
            PoisonMessageBehavior = PoisonMessageBehavior.ContinueAfterDeadLetter,
        };
        var poison = Assert.Throws<InvalidOperationException>(() =>
            TransactionalWorkerValidator.Validate<CustomTransformConsumer, string, CustomPayload, string, CustomPayload>(
                configuration, registration, null, codec, null, codec));
        Assert.Contains("HandleDeadLetterAsync", poison.Message);
    }

    [Fact]
    public void Separate_engine_has_no_cluster_or_sharding_override_surface()
    {
        var method = typeof(KafkaHighThroughputBuilder)
            .GetMethods()
            .Single(candidate => candidate.Name == nameof(KafkaHighThroughputBuilder.AddTransactionalTopicConsumer));
        var parameters = method.GetParameters();

        Assert.Equal(new[] { "transactionalId", "transactionTimeout" }, parameters.Select(parameter => parameter.Name));
    }

    private static TransactionalBatchExecutor<string, string, string, string> Executor(
        RecordingSession session,
        int retryMaxAttempts,
        PoisonMessageBehavior poisonBehavior = PoisonMessageBehavior.StopConsumer) =>
        new(
            session,
            TimeSpan.FromSeconds(10),
            retryMaxAttempts,
            TimeSpan.Zero,
            poisonBehavior,
            BatchProcessingMode.OrderedByPartition,
            1,
            abortOnCancellation: true);

    private static KafkaConsumerSettings Settings() => new()
    {
        ConsumerConfig = new ConsumerConfig
        {
            BootstrapServers = "localhost:9092",
            GroupId = "transaction-tests",
            EnableAutoCommit = false,
            MaxPollIntervalMs = 300_000,
        },
        Topics = new[] { "input" },
        BatchMaxSize = 10,
    };

    private static KafkaConsumerWorkerConfiguration Configuration() => new()
    {
        Settings = Settings(),
        RetryMaxAttempts = 3,
        RetryInitialDelay = TimeSpan.FromMilliseconds(10),
    };

    private static ConsumeResult<string, string> Message(long offset, int partition = 0) => new()
    {
        Topic = "input",
        Partition = partition,
        Offset = offset,
        Message = new Message<string, string> { Key = "key", Value = "value" },
    };

    private sealed class TransformConsumer : IKafkaTransactionalTopicConsumer<string, string, string, string>
    {
        public string ConsumerName => "transaction-test";
        public Task HandleAsync(ConsumeResult<string, string> message, IKafkaTransactionContext<string, string> transaction, CancellationToken cancellationToken) =>
            Task.CompletedTask;
    }

    private sealed class SecondTransformConsumer : IKafkaTransactionalTopicConsumer<string, string, string, string>
    {
        public string ConsumerName => "transaction-test-2";
        public Task HandleAsync(ConsumeResult<string, string> message, IKafkaTransactionContext<string, string> transaction, CancellationToken cancellationToken) =>
            Task.CompletedTask;
    }

    private sealed record CustomPayload(string Value);

    private sealed class CustomTransformConsumer :
        IKafkaTransactionalTopicConsumer<string, CustomPayload, string, CustomPayload>
    {
        public string ConsumerName => "custom";
        public Task HandleAsync(ConsumeResult<string, CustomPayload> message, IKafkaTransactionContext<string, CustomPayload> transaction, CancellationToken cancellationToken) =>
            Task.CompletedTask;
    }

    private sealed class RecordingSession : ITransactionalKafkaSession<string, string, string, string>
    {
        public List<string> Events { get; } = new();
        public Queue<Exception> ProduceFailures { get; init; } = new();
        public Queue<Exception> SendOffsetsFailures { get; init; } = new();
        public int AssignmentGeneration => 1;
        public IReadOnlyList<TopicPartition> Assignment => new[] { new TopicPartition("input", 0) };

        public void Subscribe(IEnumerable<string> topics) => Events.Add("subscribe");
        public ConsumeResult<string, string>? Consume(TimeSpan timeout) => null;
        public void InitTransactions(TimeSpan timeout) => Events.Add("init");
        public void BeginTransaction() => Events.Add("begin");

        public Task<DeliveryResult<string, string>> ProduceAsync(
            string topic,
            Message<string, string> message,
            CancellationToken cancellationToken)
        {
            Events.Add("produce");
            if (ProduceFailures.TryDequeue(out var failure))
                return Task.FromException<DeliveryResult<string, string>>(failure);
            return Task.FromResult<DeliveryResult<string, string>>(null!);
        }

        public void SendOffsetsToTransaction(IReadOnlyList<TopicPartitionOffset> offsets, TimeSpan timeout)
        {
            Events.Add($"offsets:{offsets.Single().Offset.Value}");
            if (SendOffsetsFailures.TryDequeue(out var failure))
                throw failure;
        }

        public void CommitTransaction() => Events.Add("commit");
        public void AbortTransaction() => Events.Add("abort");
        public void Close() => Events.Add("close");
        public void Dispose() => Events.Add("dispose");
    }
}

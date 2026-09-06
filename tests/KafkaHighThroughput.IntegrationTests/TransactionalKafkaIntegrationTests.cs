using Confluent.Kafka;
using Confluent.Kafka.Admin;
using KafkaHighThroughput.Consumer.Abstractions;
using KafkaHighThroughput.Hosting;
using KafkaHighThroughput.Hosting.Abstractions;
using KafkaHighThroughput.Hosting.Health;
using KafkaHighThroughput.Hosting.Internal;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging.Abstractions;

namespace KafkaHighThroughput.IntegrationTests;

[Collection(KafkaCollection.Name)]
public sealed class TransactionalKafkaIntegrationTests
{
    private readonly KafkaFixture _fixture;
    public TransactionalKafkaIntegrationTests(KafkaFixture fixture) => _fixture = fixture;

    [DockerKafkaFact]
    public async Task Successful_transform_publishes_output_and_input_offset_atomically()
    {
        var (input, output) = await CreateTopicsAsync();
        var group = $"txn-success-{Guid.NewGuid():N}";
        var state = new TransactionalHandlerState(output)
        {
            Handle = static async (message, transaction, topic, ct) =>
                await transaction.ProduceAsync(topic, message.Message.Key, $"mapped:{message.Message.Value}", ct),
        };
        using var host = CreateHost(state, group, input, $"txn-success-{Guid.NewGuid():N}");

        await host.StartAsync();
        try
        {
            await ProduceAsync(input, "one");
            var visible = ConsumeOne(output, IsolationLevel.ReadCommitted);
            Assert.Equal("mapped:one", visible.Message.Value);
            await WaitForCommittedOffsetAsync(group, new TopicPartition(input, 0), 1);
        }
        finally
        {
            await host.StopAsync().WaitAsync(TimeSpan.FromSeconds(20));
        }
    }

    [DockerKafkaFact]
    public async Task Aborted_output_is_invisible_and_input_replays_after_worker_restart()
    {
        var (input, output) = await CreateTopicsAsync();
        var group = $"txn-replay-{Guid.NewGuid():N}";
        var transactionalId = $"txn-replay-{Guid.NewGuid():N}";
        var failed = new TransactionalHandlerState(output)
        {
            Handle = static async (message, transaction, topic, ct) =>
            {
                await transaction.ProduceAsync(topic, message.Message.Key, "hidden", ct);
                throw new InvalidOperationException("fail after produce");
            },
        };
        using (var firstHost = CreateHost(failed, group, input, transactionalId, retryMaxAttempts: 1))
        {
            await firstHost.StartAsync();
            await ProduceAsync(input, "one");
            await failed.Attempted.Task.WaitAsync(TimeSpan.FromSeconds(20));
            Assert.Null(TryConsumeOne(output, IsolationLevel.ReadCommitted, TimeSpan.FromSeconds(2)));
            await firstHost.StopAsync().WaitAsync(TimeSpan.FromSeconds(20));
        }

        var replay = new TransactionalHandlerState(output)
        {
            Handle = static async (message, transaction, topic, ct) =>
                await transaction.ProduceAsync(topic, message.Message.Key, "visible", ct),
        };
        using var secondHost = CreateHost(replay, group, input, transactionalId, retryMaxAttempts: 1);
        await secondHost.StartAsync();
        try
        {
            var visible = ConsumeVisibleValues(output, IsolationLevel.ReadCommitted);
            Assert.Equal(new[] { "visible" }, visible);
            await WaitForCommittedOffsetAsync(group, new TopicPartition(input, 0), 1);
        }
        finally
        {
            await secondHost.StopAsync().WaitAsync(TimeSpan.FromSeconds(20));
        }
    }

    [DockerKafkaFact]
    public async Task Restart_with_same_identity_fences_previous_instance_and_resolves_open_transaction()
    {
        var (_, output) = await CreateTopicsAsync();
        var transactionalId = $"txn-fence-{Guid.NewGuid():N}";
        var config = new ConsumerConfig
        {
            BootstrapServers = _fixture.BootstrapServers,
            GroupId = $"txn-fence-group-{Guid.NewGuid():N}",
            EnableAutoCommit = false,
        };
        var factory = new TransactionalKafkaSessionFactory(NullLoggerFactory.Instance);
        using var first = factory.Create<string, string, string, string>(
            config, transactionalId, TimeSpan.FromSeconds(10), new KafkaConsumerHealthState("first"), null, null, null, null);
        first.InitTransactions(TimeSpan.FromSeconds(10));
        first.BeginTransaction();
        await first.ProduceAsync(output, new Message<string, string> { Key = "key", Value = "old" }, CancellationToken.None);

        using var replacement = factory.Create<string, string, string, string>(
            config, transactionalId, TimeSpan.FromSeconds(10), new KafkaConsumerHealthState("replacement"), null, null, null, null);
        replacement.InitTransactions(TimeSpan.FromSeconds(10));
        Assert.Throws<KafkaException>(first.CommitTransaction);

        replacement.BeginTransaction();
        await replacement.ProduceAsync(output, new Message<string, string> { Key = "key", Value = "new" }, CancellationToken.None);
        replacement.CommitTransaction();

        var visible = ConsumeVisibleValues(output, IsolationLevel.ReadCommitted);
        Assert.Equal(new[] { "new" }, visible);
    }

    [DockerKafkaFact]
    public async Task Rebalance_during_processing_does_not_commit_stale_transaction_or_duplicate_output()
    {
        var (input, output) = await CreateTopicsAsync();
        var group = $"txn-rebalance-{Guid.NewGuid():N}";
        var firstState = new TransactionalHandlerState(output);
        firstState.Handle = async (message, transaction, topic, ct) =>
        {
            await transaction.ProduceAsync(topic, message.Message.Key, "first-attempt", ct);
            firstState.Started.TrySetResult();
            await firstState.Release.Task.WaitAsync(ct);
        };
        var secondState = new TransactionalHandlerState(output)
        {
            Handle = static async (message, transaction, topic, ct) =>
                await transaction.ProduceAsync(topic, message.Message.Key, "new-owner", ct),
        };
        using var firstHost = CreateHost(firstState, group, input, $"txn-rebalance-a-{Guid.NewGuid():N}");
        using var secondHost = CreateHost(secondState, group, input, $"txn-rebalance-b-{Guid.NewGuid():N}");

        await firstHost.StartAsync();
        await ProduceAsync(input, "one");
        await firstState.Started.Task.WaitAsync(TimeSpan.FromSeconds(20));
        await secondHost.StartAsync();
        await Task.Delay(TimeSpan.FromSeconds(3));
        firstState.Release.TrySetResult();

        try
        {
            var visible = ConsumeVisibleValues(output, IsolationLevel.ReadCommitted, TimeSpan.FromSeconds(30));
            Assert.Single(visible);
            Assert.Contains(visible[0], new[] { "first-attempt", "new-owner" });
            await WaitForCommittedOffsetAsync(group, new TopicPartition(input, 0), 1);
        }
        finally
        {
            await firstHost.StopAsync().WaitAsync(TimeSpan.FromSeconds(20));
            await secondHost.StopAsync().WaitAsync(TimeSpan.FromSeconds(20));
        }
    }

    [DockerKafkaFact]
    public async Task Transactional_dead_letter_and_input_offset_commit_atomically()
    {
        var (input, deadLetter) = await CreateTopicsAsync();
        var group = $"txn-dlq-{Guid.NewGuid():N}";
        var state = new TransactionalHandlerState(deadLetter)
        {
            Handle = static (_, _, _, _) => Task.FromException(new InvalidOperationException("poison")),
            DeadLetter = static async (message, exception, transaction, topic, ct) =>
                await transaction.ProduceAsync(topic, message.Message.Key, $"dlq:{message.Message.Value}:{exception.Message}", ct),
        };
        using var host = CreateHost(
            state,
            group,
            input,
            $"txn-dlq-{Guid.NewGuid():N}",
            retryMaxAttempts: 1,
            poisonBehavior: PoisonMessageBehavior.ContinueAfterDeadLetter);

        await host.StartAsync();
        try
        {
            await ProduceAsync(input, "bad");
            var visible = ConsumeOne(deadLetter, IsolationLevel.ReadCommitted);
            Assert.Equal("dlq:bad:poison", visible.Message.Value);
            await WaitForCommittedOffsetAsync(group, new TopicPartition(input, 0), 1);
        }
        finally
        {
            await host.StopAsync().WaitAsync(TimeSpan.FromSeconds(20));
        }
    }

    private IHost CreateHost(
        TransactionalHandlerState state,
        string group,
        string input,
        string transactionalId,
        int retryMaxAttempts = 1,
        PoisonMessageBehavior poisonBehavior = PoisonMessageBehavior.StopConsumer)
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Configuration.AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["KafkaConsumerWorkers:Consumers:0:Name"] = TransactionalTestConsumer.Name,
            ["KafkaConsumerWorkers:Consumers:0:BootstrapServers"] = _fixture.BootstrapServers,
            ["KafkaConsumerWorkers:Consumers:0:GroupId"] = group,
            ["KafkaConsumerWorkers:Consumers:0:Topics:0"] = input,
            ["KafkaConsumerWorkers:Consumers:0:FetchMinBytes"] = "1",
            ["KafkaConsumerWorkers:Consumers:0:FetchWaitMaxMs"] = "10",
            ["KafkaConsumerWorkers:Consumers:0:SessionTimeoutMs"] = "6000",
            ["KafkaConsumerWorkers:Consumers:0:MaxPollIntervalMs"] = "120000",
            ["KafkaConsumerWorkers:Consumers:0:ChannelCapacity"] = "16",
            ["KafkaConsumerWorkers:Consumers:0:BatchMaxSize"] = "1",
            ["KafkaConsumerWorkers:Consumers:0:BatchMaxLingerMs"] = "0",
            ["KafkaConsumerWorkers:Consumers:0:PollTimeoutMs"] = "50",
            ["KafkaConsumerWorkers:Consumers:0:MaxDegreeOfParallelism"] = "1",
            ["KafkaConsumerWorkers:Consumers:0:RetryMaxAttempts"] = retryMaxAttempts.ToString(),
            ["KafkaConsumerWorkers:Consumers:0:RetryInitialDelayMs"] = "0",
            ["KafkaConsumerWorkers:Consumers:0:PoisonMessageBehavior"] = poisonBehavior.ToString(),
            ["KafkaConsumerWorkers:Consumers:0:ShutdownDrainTimeoutSeconds"] = "10",
        });
        builder.Services.AddSingleton(state);
        builder.Services
            .AddKafkaHighThroughput(builder.Configuration)
            .AddConsumerWorkers()
            .AddTransactionalTopicConsumer<TransactionalTestConsumer, string, string, string, string>(
                transactionalId,
                TimeSpan.FromSeconds(10));
        return builder.Build();
    }

    private async Task<(string Input, string Output)> CreateTopicsAsync()
    {
        var input = $"kht-txn-in-{Guid.NewGuid():N}";
        var output = $"kht-txn-out-{Guid.NewGuid():N}";
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = _fixture.BootstrapServers }).Build();
        await admin.CreateTopicsAsync(new[]
        {
            new TopicSpecification { Name = input, NumPartitions = 1, ReplicationFactor = 1 },
            new TopicSpecification { Name = output, NumPartitions = 1, ReplicationFactor = 1 },
        });
        return (input, output);
    }

    private async Task ProduceAsync(string topic, string value)
    {
        using var producer = new ProducerBuilder<string, string>(new ProducerConfig
        {
            BootstrapServers = _fixture.BootstrapServers,
            Acks = Acks.All,
        }).Build();
        var result = await producer.ProduceAsync(topic, new Message<string, string> { Key = value, Value = value });
        Assert.Equal(PersistenceStatus.Persisted, result.Status);
    }

    private ConsumeResult<string, string> ConsumeOne(
        string topic,
        IsolationLevel isolationLevel,
        TimeSpan? timeout = null) =>
        TryConsumeOne(topic, isolationLevel, timeout ?? TimeSpan.FromSeconds(20))
        ?? throw new TimeoutException($"Expected a visible record on {topic}.");

    private ConsumeResult<string, string>? TryConsumeOne(
        string topic,
        IsolationLevel isolationLevel,
        TimeSpan timeout)
    {
        using var consumer = new ConsumerBuilder<string, string>(new ConsumerConfig
        {
            BootstrapServers = _fixture.BootstrapServers,
            GroupId = $"txn-observer-{Guid.NewGuid():N}",
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = false,
            IsolationLevel = isolationLevel,
        }).Build();
        consumer.Subscribe(topic);
        var deadline = DateTime.UtcNow + timeout;
        while (DateTime.UtcNow < deadline)
        {
            var result = consumer.Consume(TimeSpan.FromMilliseconds(200));
            if (result is not null && !result.IsPartitionEOF)
                return result;
        }
        return null;
    }

    private IReadOnlyList<string> ConsumeVisibleValues(
        string topic,
        IsolationLevel isolationLevel,
        TimeSpan? timeout = null)
    {
        using var consumer = new ConsumerBuilder<string, string>(new ConsumerConfig
        {
            BootstrapServers = _fixture.BootstrapServers,
            GroupId = $"txn-observer-{Guid.NewGuid():N}",
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = false,
            IsolationLevel = isolationLevel,
        }).Build();
        consumer.Subscribe(topic);

        var values = new List<string>();
        var firstRecordDeadline = DateTime.UtcNow + (timeout ?? TimeSpan.FromSeconds(20));
        DateTime? quietDeadline = null;
        while (DateTime.UtcNow < (quietDeadline ?? firstRecordDeadline))
        {
            var result = consumer.Consume(TimeSpan.FromMilliseconds(200));
            if (result is null || result.IsPartitionEOF)
                continue;

            values.Add(result.Message.Value);
            quietDeadline = DateTime.UtcNow + TimeSpan.FromSeconds(2);
        }

        if (values.Count == 0)
            throw new TimeoutException($"Expected a visible record on {topic}.");
        return values;
    }

    private async Task WaitForCommittedOffsetAsync(string group, TopicPartition partition, Offset expected)
    {
        using var observer = new ConsumerBuilder<string, string>(new ConsumerConfig
        {
            BootstrapServers = _fixture.BootstrapServers,
            GroupId = group,
            EnableAutoCommit = false,
        }).Build();
        var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(20);
        while (DateTime.UtcNow < deadline)
        {
            var committed = observer.Committed(new[] { partition }, TimeSpan.FromSeconds(2)).Single();
            if (committed.Offset != Offset.Unset && committed.Offset >= expected)
                return;
            await Task.Delay(100);
        }
        throw new TimeoutException($"Expected committed offset {expected} for group {group} and {partition}.");
    }

    private sealed class TransactionalHandlerState
    {
        public TransactionalHandlerState(string outputTopic) => OutputTopic = outputTopic;
        public string OutputTopic { get; }
        public Func<ConsumeResult<string, string>, IKafkaTransactionContext<string, string>, string, CancellationToken, Task> Handle { get; set; } =
            static (_, _, _, _) => Task.CompletedTask;
        public Func<ConsumeResult<string, string>, Exception, IKafkaTransactionContext<string, string>, string, CancellationToken, Task> DeadLetter { get; set; } =
            static (_, _, _, _, _) => Task.CompletedTask;
        public TaskCompletionSource Attempted { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource Started { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource Release { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed class TransactionalTestConsumer :
        IKafkaTransactionalTopicConsumer<string, string, string, string>
    {
        public const string Name = "transactional-integration";
        private readonly TransactionalHandlerState _state;
        public TransactionalTestConsumer(TransactionalHandlerState state) => _state = state;
        public string ConsumerName => Name;

        public async Task HandleAsync(
            ConsumeResult<string, string> message,
            IKafkaTransactionContext<string, string> transaction,
            CancellationToken cancellationToken)
        {
            try
            {
                await _state.Handle(message, transaction, _state.OutputTopic, cancellationToken);
            }
            finally
            {
                _state.Attempted.TrySetResult();
            }
        }

        public Task HandleDeadLetterAsync(
            ConsumeResult<string, string> message,
            Exception exception,
            IKafkaTransactionContext<string, string> transaction,
            CancellationToken cancellationToken) =>
            _state.DeadLetter(message, exception, transaction, _state.OutputTopic, cancellationToken);
    }
}

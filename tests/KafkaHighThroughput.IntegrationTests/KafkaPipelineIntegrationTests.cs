using Confluent.Kafka;
using Confluent.Kafka.Admin;
using KafkaHighThroughput.Consumer.Abstractions;
using KafkaHighThroughput.Consumer.Configuration;
using KafkaHighThroughput.Consumer.Internal;
using KafkaHighThroughput.Hosting.Abstractions;
using KafkaHighThroughput.Hosting.Extensions;
using KafkaHighThroughput.Hosting.Health;
using KafkaHighThroughput.Hosting.Internal;
using KafkaHighThroughput.Producer.Configuration;
using KafkaHighThroughput.Producer.Internal;
using KafkaHighThroughput.Serialization;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging.Abstractions;

namespace KafkaHighThroughput.IntegrationTests;

[Collection(KafkaCollection.Name)]
public sealed class KafkaPipelineIntegrationTests
{
    private readonly KafkaFixture _fixture;
    public KafkaPipelineIntegrationTests(KafkaFixture fixture) => _fixture = fixture;

    [DockerKafkaFact]
    public async Task Native_auto_commit_cannot_advance_before_durable_handler_completion()
    {
        var topic = await CreateTopicAsync();
        var group = $"durable-effect-{Guid.NewGuid():N}";
        await ProduceAsync(topic, "pending-effect");
        await using var host = CreateHost(group, topic, enableNativeAutoCommit: true);
        using var cancellation = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var durableCommit = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var run = host.RunAsync(async (_, _) => { started.TrySetResult(); await durableCommit.Task; }, cancellation.Token);
        try
        {
            await started.Task.WaitAsync(TimeSpan.FromSeconds(20));
            // Allow multiple configured native auto-commit intervals to elapse.
            await Task.Delay(350);
            using var observer = CreateConsumer(group);
            var partition = new TopicPartition(topic, new Partition(0));
            Assert.True(observer.Committed([partition], TimeSpan.FromSeconds(2)).Single().Offset.Value < 1);
            durableCommit.TrySetResult();
            await WaitForCommittedOffsetAsync(group, partition, new Offset(1));
        }
        finally
        {
            durableCommit.TrySetResult();
            cancellation.Cancel();
            await run.WaitAsync(TimeSpan.FromSeconds(10));
        }
    }

    [DockerKafkaFact]
    public async Task Malformed_event_stops_consumption_and_replays_before_later_valid_events()
    {
        var topic = await CreateTopicAsync();
        var group = $"malformed-{Guid.NewGuid():N}";
        await ProduceAsync(topic, "malformed");
        await ProduceAsync(topic, "valid-after-malformed");
        await using (var host = CreateHost(group, topic, valueDeserializer: new RejectMalformedDeserializer()))
        {
            var handled = 0;
            using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));
            await Assert.ThrowsAsync<ConsumeException>(() => host.RunAsync((_, _) =>
            {
                Interlocked.Increment(ref handled);
                return Task.CompletedTask;
            }, deadline.Token).WaitAsync(TimeSpan.FromSeconds(20)));
            Assert.Equal(0, handled);
        }
        using var observer = CreateConsumer(group);
        var partition = new TopicPartition(topic, new Partition(0));
        Assert.True(observer.Committed([partition], TimeSpan.FromSeconds(2)).Single().Offset.Value < 1);
        observer.Subscribe(topic);
        Assert.Equal("malformed", ConsumeUntil(observer, _ => true).Message.Value);
        observer.Close();
    }

    [DockerKafkaFact]
    public async Task Failed_dead_letter_persistence_does_not_commit_the_source_offset()
    {
        var topic = await CreateTopicAsync();
        var group = $"failed-dlq-{Guid.NewGuid():N}";
        await ProduceAsync(topic, "poison");
        await using (var host = CreateHost(group, topic, PoisonMessageBehavior.ContinueAfterDeadLetter, new FailingDeadLetterHandler()))
        {
            using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));
            var error = await Assert.ThrowsAsync<InvalidOperationException>(() => host.RunAsync(
                (_, _) => throw new InvalidOperationException("poison"), deadline.Token).WaitAsync(TimeSpan.FromSeconds(20)));
            Assert.Equal("Dead-letter storage failed", error.Message);
        }
        using var observer = CreateConsumer(group);
        Assert.True(observer.Committed([new TopicPartition(topic, new Partition(0))], TimeSpan.FromSeconds(2)).Single().Offset.Value < 1);
    }

    [DockerKafkaFact]
    public async Task Produces_and_consumes_real_messages()
    {
        var topic = await CreateTopicAsync();
        await ProduceAsync(topic, "one");

        using var consumer = CreateConsumer($"produce-consume-{Guid.NewGuid():N}");
        consumer.Subscribe(topic);
        var result = ConsumeUntil(consumer, value => value == "one");

        Assert.Equal("one", result.Message.Value);
    }

    [DockerKafkaFact]
    public async Task Background_monitor_reports_real_committed_group_lag()
    {
        var topic = await CreateTopicAsync();
        for (var index = 0; index < 5; index++)
            await ProduceAsync(topic, $"message-{index}");

        var group = $"lag-monitor-{Guid.NewGuid():N}";
        using var consumer = CreateConsumer(group);
        consumer.Subscribe(topic);
        var first = ConsumeUntil(consumer, static value => value == "message-0");
        consumer.Commit(first);

        var health = new KafkaConsumerHealthState("lag-monitor");
        health.Assign([first.TopicPartition]);
        using var monitor = new ConsumerLagMonitor(
            new ConsumerLagMonitorSettings(TimeSpan.FromSeconds(10), TimeSpan.FromSeconds(5)),
            new KafkaConsumerLagClientFactory(),
            NullLogger<ConsumerLagMonitor>.Instance);
        using var registration = monitor.Register(
            "lag-monitor",
            new ConsumerConfig
            {
                BootstrapServers = _fixture.BootstrapServers,
                GroupId = group,
            },
            NullConsumerMetrics.Instance,
            health);

        var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(30);
        while (DateTime.UtcNow < deadline && health.Snapshot().MaximumObservedLag != 4)
        {
            await monitor.SampleOnceAsync();
            if (health.Snapshot().MaximumObservedLag != 4)
                await Task.Delay(250);
        }

        Assert.NotNull(registration);
        Assert.Equal(4, health.Snapshot().MaximumObservedLag);
    }

    [DockerKafkaFact]
    public async Task Hosted_consumer_starts_handles_and_commits_a_real_message()
    {
        var topic = await CreateTopicAsync();
        var group = $"hosted-{Guid.NewGuid():N}";
        var probe = new HostedConsumerProbe();
        var builder = Host.CreateApplicationBuilder();
        builder.Configuration.AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["KafkaConsumerWorkers:Consumers:0:Name"] = HostedTopicConsumer.Name,
            ["KafkaConsumerWorkers:Consumers:0:BootstrapServers"] = _fixture.BootstrapServers,
            ["KafkaConsumerWorkers:Consumers:0:GroupId"] = group,
            ["KafkaConsumerWorkers:Consumers:0:Topics:0"] = topic,
            ["KafkaConsumerWorkers:Consumers:0:FetchMinBytes"] = "1",
            ["KafkaConsumerWorkers:Consumers:0:ChannelCapacity"] = "16",
            ["KafkaConsumerWorkers:Consumers:0:BatchMaxSize"] = "1",
            ["KafkaConsumerWorkers:Consumers:0:BatchMaxLingerMs"] = "10",
            ["KafkaConsumerWorkers:Consumers:0:PollTimeoutMs"] = "50",
            ["KafkaConsumerWorkers:Consumers:0:MaxDegreeOfParallelism"] = "1",
            ["KafkaConsumerWorkers:Consumers:0:ShutdownDrainTimeoutSeconds"] = "10",
        });
        builder.Services.AddSingleton(probe);
        builder.Services.AddKafkaConsumerWorkers(builder.Configuration);
        builder.Services.AddKafkaTopicConsumer<HostedTopicConsumer, string, string>();
        using var application = builder.Build();

        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        await application.StartAsync(timeout.Token);
        try
        {
            await ProduceAsync(topic, "hosted-message");

            var received = await probe.Received.Task.WaitAsync(TimeSpan.FromSeconds(20));
            Assert.Equal("hosted-message", received.Message.Value);
            await WaitForCommittedOffsetAsync(group, received.TopicPartition, received.Offset + 1);
        }
        finally
        {
            await application.StopAsync(CancellationToken.None)
                .WaitAsync(TimeSpan.FromSeconds(20));
        }
    }

    [DockerKafkaFact]
    public async Task Manual_commit_resumes_at_the_next_offset()
    {
        var topic = await CreateTopicAsync();
        var group = $"manual-commit-{Guid.NewGuid():N}";
        await ProduceAsync(topic, "first");
        await ProduceAsync(topic, "second");

        using (var firstConsumer = CreateConsumer(group))
        {
            firstConsumer.Subscribe(topic);
            var first = ConsumeUntil(firstConsumer, value => value == "first");
            firstConsumer.Commit(first);
            firstConsumer.Close();
        }

        using var resumedConsumer = CreateConsumer(group);
        resumedConsumer.Subscribe(topic);
        var resumed = ConsumeUntil(resumedConsumer, value => true);
        Assert.Equal("second", resumed.Message.Value);
    }

    [DockerKafkaFact]
    public async Task Poison_message_with_stop_consumer_is_dead_lettered_and_not_committed()
    {
        var topic = await CreateTopicAsync();
        var group = $"poison-stop-{Guid.NewGuid():N}";
        await ProduceAsync(topic, "poison");
        var sink = new RecordingDeadLetterHandler();
        await using var host = CreateHost(group, topic, PoisonMessageBehavior.StopConsumer, sink);
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        var error = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            host.RunAsync(
                    (_, _) => throw new InvalidOperationException("poison"),
                    cts.Token)
                .WaitAsync(TimeSpan.FromSeconds(20)));

        Assert.Equal("poison", error.Message);
        Assert.Equal(1, sink.Count);

        using var resumed = CreateConsumer(group);
        resumed.Subscribe(topic);
        Assert.Equal("poison", ConsumeUntil(resumed, _ => true).Message.Value);
    }

    [DockerKafkaFact]
    public async Task Poison_message_with_continue_after_dead_letter_is_committed()
    {
        var topic = await CreateTopicAsync();
        var group = $"poison-continue-{Guid.NewGuid():N}";
        await ProduceAsync(topic, "poison");
        var sink = new RecordingDeadLetterHandler();
        await using var host = CreateHost(group, topic, PoisonMessageBehavior.ContinueAfterDeadLetter, sink);
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var runTask = host.RunAsync(
            (_, _) => throw new InvalidOperationException("poison"),
            cts.Token);

        try
        {
            var deadLettered = await sink.Received.Task.WaitAsync(TimeSpan.FromSeconds(20));
            await WaitForCommittedOffsetAsync(group, deadLettered.TopicPartition, deadLettered.Offset + 1);
        }
        finally
        {
            cts.Cancel();
            await runTask.WaitAsync(TimeSpan.FromSeconds(15));
        }

        await ProduceAsync(topic, "after-poison");
        using var resumed = CreateConsumer(group);
        resumed.Subscribe(topic);
        Assert.Equal("after-poison", ConsumeUntil(resumed, _ => true).Message.Value);
    }

    [DockerKafkaFact]
    public async Task Revoked_assignment_cannot_commit_after_stale_handler_completes()
    {
        var topic = await CreateTopicAsync(partitions: 2);
        var group = $"rebalance-{Guid.NewGuid():N}";
        await ProduceToPartitionAsync(topic, 0, "partition-zero");
        await ProduceToPartitionAsync(topic, 1, "partition-one");
        await using var host = CreateHost(
            group,
            topic,
            batchMaxSize: 2,
            batchMaxLinger: TimeSpan.FromSeconds(2));
        using var hostCts = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var handlersStarted = 0;
        var allHandlersStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseHandlers = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var hostTask = host.RunAsync(async (_, _) =>
        {
            if (Interlocked.Increment(ref handlersStarted) == 2)
                allHandlersStarted.TrySetResult();
            await releaseHandlers.Task;
        }, hostCts.Token);

        try
        {
            await allHandlersStarted.Task.WaitAsync(TimeSpan.FromSeconds(20));

            using var second = CreateConsumer(group);
            second.Subscribe(topic);
            ConsumeResult<string, string>? replayed = null;
            var assignmentDeadline = DateTime.UtcNow + TimeSpan.FromSeconds(30);
            while (DateTime.UtcNow < assignmentDeadline && second.Assignment.Count == 0)
            {
                var consumed = second.Consume(TimeSpan.FromMilliseconds(100));
                if (consumed is not null && !consumed.IsPartitionEOF)
                    replayed = consumed;
            }

            var transferred = Assert.Single(second.Assignment);
            var expectedReplay = $"partition-{(transferred.Partition.Value == 0 ? "zero" : "one")}";
            if (replayed?.TopicPartition != transferred)
                replayed = ConsumeUntil(second, value => value == expectedReplay);

            Assert.NotNull(replayed);
            Assert.Equal(expectedReplay, replayed.Message.Value);

            releaseHandlers.TrySetResult();

            var retained = new TopicPartition(
                topic,
                new Partition(transferred.Partition.Value == 0 ? 1 : 0));
            await WaitForCommittedOffsetAsync(group, retained, new Offset(1));

            var transferredCommit = second.Committed([transferred], TimeSpan.FromSeconds(2)).Single();
            Assert.True(
                transferredCommit.Offset == Offset.Unset || transferredCommit.Offset.Value < 1,
                $"Stale owner committed {transferredCommit.Offset} for revoked {transferred}.");

            await ProduceToPartitionAsync(topic, transferred.Partition.Value, "after-rebalance");
            Assert.Equal(
                "after-rebalance",
                ConsumeUntil(second, value => value == "after-rebalance").Message.Value);

            second.Close();
        }
        finally
        {
            releaseHandlers.TrySetResult();
            hostCts.Cancel();
            await hostTask.WaitAsync(TimeSpan.FromSeconds(15));
        }
        Assert.Equal(2, Volatile.Read(ref handlersStarted));
    }

    [DockerKafkaFact]
    public async Task Dispatcher_reports_missing_topic_when_auto_creation_is_disabled()
    {
        await using var producer = CreateDispatcher(allowAutoCreateTopics: false, messageTimeoutMs: 3_000);
        var topic = $"missing-{Guid.NewGuid():N}";

        var error = await Assert.ThrowsAsync<ProduceException<string, string>>(() =>
            producer.ProduceAndWaitForDeliveryAsync(topic, "key", "value")
                .WaitAsync(TimeSpan.FromSeconds(10)));

        Assert.NotEqual(ErrorCode.NoError, error.Error.Code);
    }

    [DockerKafkaFact]
    public async Task Graceful_shutdown_waits_for_in_flight_handler_and_commits_it()
    {
        var topic = await CreateTopicAsync();
        var group = $"graceful-{Guid.NewGuid():N}";
        await ProduceAsync(topic, "in-flight");
        var settings = new KafkaConsumerSettings
        {
            ConsumerConfig = new ConsumerConfig
            {
                BootstrapServers = _fixture.BootstrapServers,
                GroupId = group,
                EnableAutoCommit = false,
                AutoOffsetReset = AutoOffsetReset.Earliest,
            },
            Topics = new[] { topic },
            ChannelCapacity = 16,
            DeferredBufferCapacity = 4,
            BatchMaxSize = 1,
            BatchMaxLinger = TimeSpan.FromMilliseconds(10),
            PollTimeout = TimeSpan.FromMilliseconds(50),
            MaxDegreeOfParallelism = 1,
            ShutdownDrainTimeout = TimeSpan.FromSeconds(10),
        };
        var retry = new ExponentialBackoffRetryPolicy<string, string>(
            1,
            TimeSpan.Zero,
            NullDeadLetterHandler<string, string>.Instance,
            NullConsumerMetrics.Instance,
            NullLogger.Instance);
        await using var host = new KafkaBatchConsumerHost<string, string>(
            settings,
            new SizeOrLingerBatchAccumulator<string, string>(1, TimeSpan.Zero),
            new ParallelBatchProcessor<string, string>(1, retry),
            NullConsumerMetrics.Instance,
            NullLoggerFactory.Instance);
        var handlerStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseHandler = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var runTask = host.RunAsync(async (_, _) =>
        {
            handlerStarted.TrySetResult();
            await releaseHandler.Task;
        }, cts.Token);

        try
        {
            await handlerStarted.Task.WaitAsync(TimeSpan.FromSeconds(20));
            cts.Cancel();
            await Task.Delay(200);
            Assert.False(runTask.IsCompleted);
        }
        finally
        {
            releaseHandler.TrySetResult();
            cts.Cancel();
            await runTask.WaitAsync(TimeSpan.FromSeconds(15));
        }

        await ProduceAsync(topic, "after-restart");
        using var resumed = CreateConsumer(group);
        resumed.Subscribe(topic);
        Assert.Equal("after-restart", ConsumeUntil(resumed, _ => true).Message.Value);
    }

    [DockerKafkaFact]
    public async Task Bounded_shutdown_commits_work_completed_before_the_deadline()
    {
        var topic = await CreateTopicAsync();
        var group = $"bounded-complete-{Guid.NewGuid():N}";
        await ProduceAsync(topic, "bounded-complete");
        await using var host = CreateHost(
            group,
            topic,
            shutdownMode: ConsumerShutdownMode.Bounded,
            shutdownDrainTimeout: TimeSpan.FromSeconds(5));
        var handlerStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseHandler = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var cancellation = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var runTask = host.RunAsync(async (_, _) =>
        {
            handlerStarted.TrySetResult();
            await releaseHandler.Task;
        }, cancellation.Token);

        await handlerStarted.Task.WaitAsync(TimeSpan.FromSeconds(20));
        cancellation.Cancel();
        releaseHandler.TrySetResult();
        await runTask.WaitAsync(TimeSpan.FromSeconds(10));

        var partition = new TopicPartition(topic, new Partition(0));
        await WaitForCommittedOffsetAsync(group, partition, new Offset(1));
    }

    [DockerKafkaFact]
    public async Task Bounded_deadline_replays_processed_but_uncommitted_work()
    {
        var topic = await CreateTopicAsync();
        var group = $"bounded-replay-{Guid.NewGuid():N}";
        await ProduceAsync(topic, "replay-me");
        var releaseHandler = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var externalEffectObserved = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var host = CreateHost(
            group,
            topic,
            shutdownMode: ConsumerShutdownMode.Bounded,
            shutdownDrainTimeout: TimeSpan.FromMilliseconds(300));
        var hostDisposed = false;
        using var cancellation = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var runTask = host.RunAsync(async (_, _) =>
        {
            externalEffectObserved.TrySetResult();
            await releaseHandler.Task; // deliberately ignores cancellation
        }, cancellation.Token);

        try
        {
            await externalEffectObserved.Task.WaitAsync(TimeSpan.FromSeconds(20));
            var stopwatch = System.Diagnostics.Stopwatch.StartNew();
            cancellation.Cancel();
            await runTask.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.InRange(stopwatch.Elapsed, TimeSpan.FromMilliseconds(200), TimeSpan.FromSeconds(2));
            await host.DisposeAsync();
            hostDisposed = true;

            using var resumed = CreateConsumer(group);
            resumed.Subscribe(topic);
            Assert.Equal("replay-me", ConsumeUntil(resumed, _ => true).Message.Value);
        }
        finally
        {
            releaseHandler.TrySetResult();
            if (!hostDisposed)
                await host.DisposeAsync();
        }
    }

    [DockerKafkaFact]
    public async Task Broker_interruption_during_commit_recovers_without_offset_loss()
    {
        var topic = await CreateTopicAsync();
        var group = $"commit-interruption-{Guid.NewGuid():N}";
        await ProduceAsync(topic, "commit-interrupted");
        var handlerStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseHandler = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var host = CreateHost(
            group,
            topic,
            shutdownMode: ConsumerShutdownMode.Bounded,
            shutdownDrainTimeout: TimeSpan.FromSeconds(3));
        using var cancellation = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var runTask = host.RunAsync(async (_, _) =>
        {
            handlerStarted.TrySetResult();
            await releaseHandler.Task;
        }, cancellation.Token);

        var brokerPaused = false;
        var hostDisposed = false;
        try
        {
            await handlerStarted.Task.WaitAsync(TimeSpan.FromSeconds(20));
            await _fixture.PauseKafkaAsync();
            brokerPaused = true;
            releaseHandler.TrySetResult();
            cancellation.Cancel();
            await Task.Delay(TimeSpan.FromMilliseconds(500));
            Assert.False(runTask.IsCompleted);

            await _fixture.UnpauseKafkaAsync();
            brokerPaused = false;
            await Task.Delay(TimeSpan.FromSeconds(1));
            await runTask.WaitAsync(TimeSpan.FromSeconds(10));
            await host.DisposeAsync();
            hostDisposed = true;

            await ProduceAsync(topic, "after-interruption");
            using var resumed = CreateConsumer(group);
            resumed.Subscribe(topic);
            var resumedValue = ConsumeUntil(resumed, _ => true).Message.Value;
            Assert.Contains(resumedValue, new[] { "commit-interrupted", "after-interruption" });
        }
        finally
        {
            releaseHandler.TrySetResult();
            cancellation.Cancel();
            if (brokerPaused)
                await _fixture.UnpauseKafkaAsync();
            if (!hostDisposed && runTask.IsCompleted)
                await host.DisposeAsync();
        }
    }

    private async Task<string> CreateTopicAsync(int partitions = 1)
    {
        var topic = $"kht-{Guid.NewGuid():N}";
        using var admin = new AdminClientBuilder(new AdminClientConfig
        {
            BootstrapServers = _fixture.BootstrapServers,
        }).Build();
        await admin.CreateTopicsAsync(new[]
        {
            new TopicSpecification { Name = topic, NumPartitions = partitions, ReplicationFactor = 1 },
        });
        return topic;
    }

    private async Task ProduceAsync(string topic, string value)
    {
        await using var producer = CreateDispatcher();
        var result = await producer.ProduceAndWaitForDeliveryAsync(topic, value, value);
        Assert.Equal(PersistenceStatus.Persisted, result.Status);
    }

    private async Task ProduceToPartitionAsync(string topic, int partition, string value)
    {
        using var producer = new ProducerBuilder<string, string>(new ProducerConfig
        {
            BootstrapServers = _fixture.BootstrapServers,
        }).Build();
        await producer.ProduceAsync(
            new TopicPartition(topic, new Partition(partition)),
            new Message<string, string> { Key = value, Value = value });
        producer.Flush(TimeSpan.FromSeconds(10));
    }

    private KafkaProducerDispatcher<string, string> CreateDispatcher(
        bool allowAutoCreateTopics = true,
        int messageTimeoutMs = 10_000) =>
        new(
            new KafkaProducerSettings
            {
                ProducerConfig = new ProducerConfig
                {
                    BootstrapServers = _fixture.BootstrapServers,
                    Acks = Acks.All,
                    EnableIdempotence = true,
                    AllowAutoCreateTopics = allowAutoCreateTopics,
                    MessageTimeoutMs = messageTimeoutMs,
                },
                ChannelCapacity = 64,
            },
            NullProducerMetrics.Instance,
            NullLoggerFactory.Instance,
            producerName: "integration");

    private KafkaBatchConsumerHost<string, string> CreateHost(
        string group,
        string topic,
        PoisonMessageBehavior behavior = PoisonMessageBehavior.StopConsumer,
        IDeadLetterHandler<string, string>? deadLetterHandler = null,
        int batchMaxSize = 1,
        TimeSpan? batchMaxLinger = null,
        ConsumerShutdownMode shutdownMode = ConsumerShutdownMode.Graceful,
        TimeSpan? shutdownDrainTimeout = null,
        int? socketTimeoutMs = null,
        bool enableNativeAutoCommit = false,
        IKafkaDeserializer<string>? valueDeserializer = null)
    {
        var retry = new ExponentialBackoffRetryPolicy<string, string>(
            1,
            TimeSpan.Zero,
            deadLetterHandler ?? NullDeadLetterHandler<string, string>.Instance,
            NullConsumerMetrics.Instance,
            NullLogger.Instance,
            behavior);

        var settings = ConsumerSettings(
                group,
                topic,
                batchMaxSize,
                batchMaxLinger ?? TimeSpan.Zero,
                shutdownMode,
                shutdownDrainTimeout,
                socketTimeoutMs);
        settings.ConsumerConfig.EnableAutoCommit = enableNativeAutoCommit;
        settings.ConsumerConfig.EnableAutoOffsetStore = true;
        settings.ConsumerConfig.AutoCommitIntervalMs = 100;
        return new KafkaBatchConsumerHost<string, string>(
            settings,
            new SizeOrLingerBatchAccumulator<string, string>(batchMaxSize, batchMaxLinger ?? TimeSpan.Zero),
            new ParallelBatchProcessor<string, string>(2, retry),
            NullConsumerMetrics.Instance,
            NullLoggerFactory.Instance,
            valueDeserializer: valueDeserializer);
    }

    private KafkaConsumerSettings ConsumerSettings(
        string group,
        string topic,
        int batchMaxSize = 1,
        TimeSpan? batchMaxLinger = null,
        ConsumerShutdownMode shutdownMode = ConsumerShutdownMode.Graceful,
        TimeSpan? shutdownDrainTimeout = null,
        int? socketTimeoutMs = null) => new()
    {
        ConsumerConfig = new ConsumerConfig
        {
            BootstrapServers = _fixture.BootstrapServers,
            GroupId = group,
            EnableAutoCommit = false,
            AutoOffsetReset = AutoOffsetReset.Earliest,
            PartitionAssignmentStrategy = PartitionAssignmentStrategy.CooperativeSticky,
            SessionTimeoutMs = 6_000,
            HeartbeatIntervalMs = 1_000,
            SocketTimeoutMs = socketTimeoutMs,
        },
        Topics = new[] { topic },
        ChannelCapacity = 16,
        DeferredBufferCapacity = 4,
        BatchMaxSize = batchMaxSize,
        BatchMaxLinger = batchMaxLinger ?? TimeSpan.FromMilliseconds(10),
        PollTimeout = TimeSpan.FromMilliseconds(50),
        MaxDegreeOfParallelism = 2,
        ShutdownDrainTimeout = shutdownDrainTimeout ?? TimeSpan.FromSeconds(10),
        ShutdownMode = shutdownMode,
    };

    private async Task WaitForCommittedOffsetAsync(
        string group,
        TopicPartition partition,
        Offset expected)
    {
        using var observer = CreateConsumer(group);
        var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(20);
        while (DateTime.UtcNow < deadline)
        {
            var committed = observer.Committed(new[] { partition }, TimeSpan.FromSeconds(2)).Single();
            if (committed.Offset != Offset.Unset && committed.Offset >= expected)
                return;
            await Task.Delay(100);
        }

        throw new TimeoutException($"Expected committed offset {expected} for {partition}.");
    }

    private IConsumer<string, string> CreateConsumer(string group) =>
        new ConsumerBuilder<string, string>(new ConsumerConfig
        {
            BootstrapServers = _fixture.BootstrapServers,
            GroupId = group,
            EnableAutoCommit = false,
            AutoOffsetReset = AutoOffsetReset.Earliest,
            PartitionAssignmentStrategy = PartitionAssignmentStrategy.CooperativeSticky,
        }).Build();

    private static ConsumeResult<string, string> ConsumeUntil(
        IConsumer<string, string> consumer,
        Func<string, bool> predicate)
    {
        var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(20);
        while (DateTime.UtcNow < deadline)
        {
            var result = consumer.Consume(TimeSpan.FromMilliseconds(250));
            if (result is not null && !result.IsPartitionEOF && predicate(result.Message.Value))
                return result;
        }
        throw new TimeoutException("Expected Kafka message was not consumed before the deadline.");
    }

    private sealed class RecordingDeadLetterHandler : IDeadLetterHandler<string, string>
    {
        public TaskCompletionSource<ConsumeResult<string, string>> Received { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public int Count { get; private set; }
        public Task HandleAsync(ConsumeResult<string, string> message, Exception exception, CancellationToken cancellationToken)
        {
            Count++;
            Received.TrySetResult(message);
            return Task.CompletedTask;
        }
    }

    private sealed class RejectMalformedDeserializer : IKafkaDeserializer<string>
    {
        public string Deserialize(ReadOnlySpan<byte> payload)
        {
            var value = System.Text.Encoding.UTF8.GetString(payload);
            return value == "malformed" ? throw new System.Text.Json.JsonException("Malformed business event") : value;
        }
    }

    private sealed class FailingDeadLetterHandler : IDeadLetterHandler<string, string>
    {
        public Task HandleAsync(ConsumeResult<string, string> message, Exception exception, CancellationToken cancellationToken) =>
            throw new InvalidOperationException("Dead-letter storage failed");
    }

    private sealed class HostedConsumerProbe
    {
        public TaskCompletionSource<ConsumeResult<string, string>> Received { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed class HostedTopicConsumer : IKafkaTopicConsumer<string, string>
    {
        public const string Name = "hosted-integration";
        private readonly HostedConsumerProbe _probe;

        public HostedTopicConsumer(HostedConsumerProbe probe) => _probe = probe;

        public string ConsumerName => Name;

        public Task HandleAsync(
            ConsumeResult<string, string> message,
            CancellationToken cancellationToken)
        {
            _probe.Received.TrySetResult(message);
            return Task.CompletedTask;
        }
    }
}

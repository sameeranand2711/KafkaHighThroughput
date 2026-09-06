using System.Reflection;
using System.Threading.Channels;
using Confluent.Kafka;
using KafkaHighThroughput.Consumer.Abstractions;
using KafkaHighThroughput.Consumer.Configuration;
using KafkaHighThroughput.Consumer.Internal;
using KafkaHighThroughput.Hosting.Extensions;
using KafkaHighThroughput.Hosting.Health;
using KafkaHighThroughput.Hosting.Internal;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging.Abstractions;

namespace KafkaHighThroughput.Tests;

public sealed class ConsumerLagMonitorTests
{
    [Fact]
    public async Task Background_monitor_reports_committed_group_lag_for_assigned_partitions()
    {
        var partition = new TopicPartition("orders", 0);
        var client = new RecordingLagClient(
            new Dictionary<TopicPartition, Offset> { [partition] = new Offset(100) },
            new Dictionary<TopicPartition, Offset> { [partition] = new Offset(25) });
        var metrics = new RecordingMetrics();
        var health = new KafkaConsumerHealthState("orders");
        health.Assign([partition]);
        using var monitor = Monitor(client);
        using var registration = monitor.Register(
            "orders",
            ConsumerConfig("orders-group"),
            metrics,
            health);

        await monitor.SampleOnceAsync();

        Assert.NotNull(registration);
        Assert.Equal(75, metrics.Lag[partition]);
        Assert.Equal(75, health.Snapshot().MaximumObservedLag);
        Assert.Equal(1, client.LatestQueries);
        Assert.Equal(1, client.CommittedQueries);
    }

    [Fact]
    public async Task Background_monitor_does_not_query_kafka_without_an_assignment()
    {
        var client = new RecordingLagClient(
            new Dictionary<TopicPartition, Offset>(),
            new Dictionary<TopicPartition, Offset>());
        using var monitor = Monitor(client);
        using var registration = monitor.Register(
            "orders",
            ConsumerConfig("orders-group"),
            new RecordingMetrics(),
            new KafkaConsumerHealthState("orders"));

        await monitor.SampleOnceAsync();

        Assert.NotNull(registration);
        Assert.Equal(0, client.LatestQueries);
        Assert.Equal(0, client.CommittedQueries);
    }

    [Fact]
    public async Task Background_monitor_failure_is_contained()
    {
        var partition = new TopicPartition("orders", 0);
        var client = new RecordingLagClient(
            new Dictionary<TopicPartition, Offset>(),
            new Dictionary<TopicPartition, Offset>())
        {
            Failure = new TimeoutException("broker did not answer"),
        };
        var metrics = new RecordingMetrics();
        var health = new KafkaConsumerHealthState("orders");
        health.Assign([partition]);
        using var monitor = Monitor(client);
        using var registration = monitor.Register(
            "orders",
            ConsumerConfig("orders-group"),
            metrics,
            health);

        await monitor.SampleOnceAsync();

        Assert.NotNull(registration);
        Assert.Empty(metrics.Lag);
        Assert.Equal(-1, health.Snapshot().MaximumObservedLag);
    }

    [Fact]
    public async Task Default_lag_reporting_uses_cached_watermarks_without_a_broker_query()
    {
        var partition = new TopicPartition("orders", 0);
        var consumer = WatermarkConsumerProxy.Create(new WatermarkOffsets(0, 100));
        var metrics = new RecordingMetrics();
        var owner = new ConsumerOwner<string, string>(
            Settings(),
            Channel.CreateUnbounded<ConsumeResult<string, string>>().Writer,
            metrics,
            NullLoggerFactory.Instance,
            consumerFactory: _ => consumer.Consumer);
        owner.Dispatch(Message(partition, 10));

        for (var index = 0; index < 500; index++)
            owner.MaybeReportLag(partition);

        Assert.Equal(1, consumer.CachedQueries);
        Assert.Equal(0, consumer.BrokerQueries);
        Assert.Equal(89, metrics.Lag[partition]);
        await owner.DisposeAsync();
    }

    [Fact]
    public void Lag_monitor_registration_is_opt_in_and_idempotent()
    {
        var services = new ServiceCollection();
        services.AddLogging();

        services.AddKafkaConsumerLagMonitoring();
        services.AddKafkaConsumerLagMonitoring();

        using var provider = services.BuildServiceProvider();
        Assert.Single(provider.GetServices<IHostedService>().OfType<ConsumerLagMonitor>());
    }

    [Fact]
    public void Lag_admin_client_keeps_shared_connection_settings_without_consumer_settings()
    {
        var consumerConfig = ConsumerConfig("orders-group");
        consumerConfig.ClientId = "orders-client";
        consumerConfig.SecurityProtocol = SecurityProtocol.SaslPlaintext;
        consumerConfig.SaslMechanism = SaslMechanism.Plain;
        consumerConfig.SaslUsername = "user";
        consumerConfig.SaslPassword = "password";
        consumerConfig.FetchWaitMaxMs = 250;

        var adminConfig = KafkaConsumerLagClientFactory.CreateAdminConfig(consumerConfig);
        var values = adminConfig.ToDictionary(static pair => pair.Key, static pair => pair.Value);

        Assert.Equal("127.0.0.1:1", values["bootstrap.servers"]);
        Assert.Equal("orders-client", values["client.id"]);
        Assert.Equal("user", values["sasl.username"]);
        Assert.Equal("password", values["sasl.password"]);
        Assert.DoesNotContain("group.id", values.Keys);
        Assert.DoesNotContain("fetch.wait.max.ms", values.Keys);
    }

    private static ConsumerLagMonitor Monitor(IConsumerLagClient client) => new(
        new ConsumerLagMonitorSettings(TimeSpan.FromSeconds(10), TimeSpan.FromSeconds(3)),
        new RecordingLagClientFactory(client),
        NullLogger<ConsumerLagMonitor>.Instance);

    private static ConsumerConfig ConsumerConfig(string groupId) => new()
    {
        BootstrapServers = "127.0.0.1:1",
        GroupId = groupId,
        EnableAutoCommit = false,
    };

    private static KafkaConsumerSettings Settings() => new()
    {
        ConsumerConfig = ConsumerConfig("orders-group"),
        Topics = ["orders"],
        ChannelCapacity = 4,
        BatchMaxSize = 1,
        ShutdownMode = ConsumerShutdownMode.Bounded,
    };

    private static ConsumeResult<string, string> Message(TopicPartition partition, long offset) => new()
    {
        TopicPartitionOffset = new TopicPartitionOffset(partition, offset),
        Message = new Message<string, string> { Key = "key", Value = "value" },
    };

    private sealed class RecordingLagClientFactory(IConsumerLagClient client) : IConsumerLagClientFactory
    {
        public IConsumerLagClient Create(ConsumerConfig consumerConfig) => client;
    }

    private sealed class RecordingLagClient(
        IReadOnlyDictionary<TopicPartition, Offset> latest,
        IReadOnlyDictionary<TopicPartition, Offset> committed) : IConsumerLagClient
    {
        public int LatestQueries { get; private set; }
        public int CommittedQueries { get; private set; }
        public Exception? Failure { get; init; }

        public Task<IReadOnlyDictionary<TopicPartition, Offset>> GetLatestOffsetsAsync(
            IReadOnlyList<TopicPartition> partitions,
            TimeSpan requestTimeout)
        {
            LatestQueries++;
            if (Failure is not null)
                return Task.FromException<IReadOnlyDictionary<TopicPartition, Offset>>(Failure);
            return Task.FromResult(latest);
        }

        public Task<IReadOnlyDictionary<TopicPartition, Offset>> GetCommittedOffsetsAsync(
            string groupId,
            IReadOnlyList<TopicPartition> partitions,
            TimeSpan requestTimeout)
        {
            CommittedQueries++;
            if (Failure is not null)
                return Task.FromException<IReadOnlyDictionary<TopicPartition, Offset>>(Failure);
            return Task.FromResult(committed);
        }

        public void Dispose() { }
    }

    private sealed class RecordingMetrics : IConsumerMetrics
    {
        public Dictionary<TopicPartition, long> Lag { get; } = new();
        public void RecordLag(string topic, int partition, long lag) => Lag[new TopicPartition(topic, partition)] = lag;
        public void RecordConsumed(int count = 1) { }
        public void RecordProcessed(int count = 1) { }
        public void RecordProcessingFailed(int count = 1) { }
        public void RecordBatchSize(int size) { }
        public void RecordProcessingLatency(TimeSpan elapsed) { }
        public void RecordCommitLatency(TimeSpan elapsed) { }
        public void RecordCommitFailure() { }
        public void RecordPartitionPaused(string topic, int partition) { }
        public void RecordPartitionResumed(string topic, int partition) { }
        public void RecordQueueDepth(int depth) { }
        public void RecordRetry(string topic) { }
        public void RecordDeadLetter(string topic) { }
        public void RecordRebalance(string kind) { }
        public void RecordCommitSuccess() { }
        public void RecordPoll() { }
    }

    private class WatermarkConsumerProxy : DispatchProxy
    {
        private WatermarkOffsets _watermarks = null!;
        public IConsumer<string, string> Consumer { get; private set; } = null!;
        public int CachedQueries { get; private set; }
        public int BrokerQueries { get; private set; }

        public static WatermarkConsumerProxy Create(WatermarkOffsets watermarks)
        {
            var consumer = DispatchProxy.Create<IConsumer<string, string>, WatermarkConsumerProxy>();
            var proxy = (WatermarkConsumerProxy)(object)consumer;
            proxy.Consumer = consumer;
            proxy._watermarks = watermarks;
            return proxy;
        }

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
        {
            switch (targetMethod?.Name)
            {
                case nameof(IConsumer<string, string>.GetWatermarkOffsets):
                    CachedQueries++;
                    return _watermarks;
                case nameof(IConsumer<string, string>.QueryWatermarkOffsets):
                    BrokerQueries++;
                    throw new InvalidOperationException("A broker watermark query must not run on the owner thread.");
                case "get_Assignment":
                    return Array.Empty<TopicPartition>();
                case "get_Subscription":
                    return Array.Empty<string>();
                case "get_Name":
                case "get_MemberId":
                    return "test-consumer";
                default:
                    return targetMethod?.ReturnType == typeof(void)
                        ? null
                        : targetMethod?.ReturnType.IsValueType == true
                            ? Activator.CreateInstance(targetMethod.ReturnType)
                            : null;
            }
        }
    }
}

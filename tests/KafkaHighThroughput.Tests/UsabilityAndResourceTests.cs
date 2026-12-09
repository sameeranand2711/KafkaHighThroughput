using System.Collections.Concurrent;
using Confluent.Kafka;
using KafkaHighThroughput.Consumer.Abstractions;
using KafkaHighThroughput.Consumer.Configuration;
using KafkaHighThroughput.Consumer.Internal;
using KafkaHighThroughput.Hosting;
using KafkaHighThroughput.Hosting.Extensions;
using KafkaHighThroughput.Hosting.Health;
using KafkaHighThroughput.Producer.Abstractions;
using KafkaHighThroughput.Serialization;
using KafkaHighThroughput.Serialization.Internal;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;

namespace KafkaHighThroughput.Tests;

public sealed class UsabilityAndResourceTests
{
    [Fact]
    public void System_text_json_codec_round_trips_typed_payload()
    {
        var codec = new SystemTextJsonKafkaSerializer<Payload>();
        var original = new Payload("order-42", 12.5m);

        var bytes = codec.Serialize(original);
        var restored = codec.Deserialize(bytes);

        Assert.Equal(original, restored);
    }

    [Fact]
    public async Task Fluent_builder_registers_json_codecs_and_standard_health_checks()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services
            .AddKafkaHighThroughput(new ConfigurationBuilder().Build())
            .AddJsonSerialization<Payload>()
            .AddHealthChecks();

        Assert.Single(services, service => service.ServiceType == typeof(IKafkaSerializer<Payload>));
        Assert.Single(services, service => service.ServiceType == typeof(IKafkaDeserializer<Payload>));
        await using var provider = services.BuildServiceProvider();

        Assert.IsType<SystemTextJsonKafkaSerializer<Payload>>(
            provider.GetRequiredService<IKafkaSerializer<Payload>>());
        Assert.IsType<SystemTextJsonKafkaSerializer<Payload>>(
            provider.GetRequiredService<IKafkaDeserializer<Payload>>());
        var report = await provider.GetRequiredService<HealthCheckService>().CheckHealthAsync();
        Assert.Equal(HealthStatus.Healthy, report.Status);
    }

    [Fact]
    public async Task Topic_helper_binds_topic_without_hiding_delivery_semantics()
    {
        var producer = new RecordingProducer();
        var topic = producer.ForTopic("orders");

        await topic.ProduceAsync("key", "enqueue");
        await topic.ProduceAndWaitForDeliveryAsync("key", "delivery");

        Assert.Equal("orders", topic.Topic);
        Assert.Equal(new[] { "enqueue:orders", "delivery:orders" }, producer.Calls);
        Assert.Throws<ArgumentException>(() => producer.ForTopic(" "));
    }

    [Fact]
    public async Task Ordered_processor_reuses_internal_buffers_without_losing_partition_order()
    {
        var processor = new OrderedByPartitionBatchProcessor<string, string>(
            4,
            new PassThroughRetryPolicy());

        for (var run = 0; run < 2; run++)
        {
            var observed = new ConcurrentDictionary<int, List<long>>();
            await processor.ProcessAsync(
                Batch(),
                (message, _) =>
                {
                    lock (observed.GetOrAdd(message.Partition.Value, static _ => new List<long>()))
                        observed[message.Partition.Value].Add(message.Offset.Value);
                    return Task.CompletedTask;
                },
                static _ => { },
                CancellationToken.None);

            Assert.Equal(new long[] { 0, 1, 2 }, observed[0]);
            Assert.Equal(new long[] { 0, 1, 2 }, observed[1]);
        }
    }

    [Fact]
    public async Task Standalone_consumer_registration_supplies_its_internal_health_state()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddKafkaBatchConsumer<string, string>(new KafkaConsumerSettings
        {
            ConsumerConfig = new ConsumerConfig
            {
                BootstrapServers = "localhost:9092",
                GroupId = "standalone-registration-test",
            },
            Topics = new[] { "orders" },
        });
        await using var provider = services.BuildServiceProvider();

        Assert.NotNull(provider.GetRequiredService<IKafkaBatchConsumer<string, string>>());
    }

    [Fact]
    public async Task Ordered_processor_keeps_overlapping_calls_isolated()
    {
        var processor = new OrderedByPartitionBatchProcessor<string, string>(
            4,
            new PassThroughRetryPolicy());

        static async Task<List<long>> ProcessAsync(
            OrderedByPartitionBatchProcessor<string, string> processor)
        {
            var observed = new List<long>();
            await processor.ProcessAsync(
                Enumerable.Range(0, 3).Select(offset => Message(0, offset)).ToArray(),
                async (message, cancellationToken) =>
                {
                    await Task.Delay(5, cancellationToken);
                    lock (observed)
                        observed.Add(message.Offset.Value);
                },
                static _ => { },
                CancellationToken.None);
            return observed;
        }

        var results = await Task.WhenAll(ProcessAsync(processor), ProcessAsync(processor));

        Assert.All(results, offsets => Assert.Equal(new long[] { 0, 1, 2 }, offsets));
    }

    [Fact]
    public async Task Ordered_processor_does_not_retain_unbounded_transient_partitions()
    {
        var processor = new OrderedByPartitionBatchProcessor<string, string>(
            8,
            new PassThroughRetryPolicy());
        var churnBatch = Enumerable.Range(0, 1_000)
            .Select(partition => Message(partition, 0))
            .ToArray();

        await processor.ProcessAsync(
            churnBatch,
            static (_, _) => Task.CompletedTask,
            static _ => { },
            CancellationToken.None);

        Assert.InRange(processor.RetainedPartitionCount, 0, 256);

        await processor.ProcessAsync(
            new[] { Message(0, 1), Message(1, 1) },
            static (_, _) => Task.CompletedTask,
            static _ => { },
            CancellationToken.None);

        Assert.Equal(2, processor.RetainedPartitionCount);
    }

    [Fact]
    public void Default_consumer_observability_drops_revoked_partition_state()
    {
        using var metrics = new DiagnosticsConsumerMetrics();
        metrics.RecordLag("retired-topic", 17, 42);
        metrics.ForgetPartition("retired-topic", 17);

        var health = new KafkaConsumerHealthState("orders");
        var partition = new TopicPartition("retired-topic", 17);
        health.Assign(new[] { partition });
        health.RecordLag(partition, 42);
        health.Revoke(new[] { partition });
        var snapshot = health.Snapshot();

        Assert.Equal(0, metrics.RetainedLagPartitionCount);
        Assert.Equal(0, snapshot.AssignedPartitionCount);
        Assert.Equal(-1, snapshot.MaximumObservedLag);
    }

    [Fact]
    public void Nullable_deserializer_distinguishes_tombstone_from_empty_payload()
    {
        var deserializer = new RecordingNullableDeserializer();
        var adapter = new KafkaDeserializerAdapter<string?>(deserializer);
        var context = new SerializationContext(MessageComponentType.Value, "orders");

        var tombstone = adapter.Deserialize(ReadOnlySpan<byte>.Empty, isNull: true, context);
        var empty = adapter.Deserialize(ReadOnlySpan<byte>.Empty, isNull: false, context);

        Assert.Null(tombstone);
        Assert.Equal("empty", empty);
        Assert.Equal(new[] { true, false }, deserializer.NullFlags);
    }

    [Fact]
    public void Legacy_deserializer_preserves_default_tombstone_behavior()
    {
        var deserializer = new RecordingLegacyDeserializer();
        var adapter = new KafkaDeserializerAdapter<string?>(deserializer);

        var tombstone = adapter.Deserialize(
            ReadOnlySpan<byte>.Empty,
            isNull: true,
            new SerializationContext(MessageComponentType.Value, "orders"));

        Assert.Null(tombstone);
        Assert.Equal(0, deserializer.Calls);
    }

    [Fact]
    public void Nullable_serializer_emits_a_real_kafka_tombstone()
    {
        IKafkaSerializer<string?> serializer = new TombstoneSerializer();
        var adapter = new KafkaSerializerAdapter<string?>(serializer);
        var context = new SerializationContext(MessageComponentType.Value, "orders");

        var tombstone = adapter.Serialize(null, context);
        var value = adapter.Serialize("order-42", context);

        Assert.Null(tombstone);
        Assert.Equal("order-42"u8.ToArray(), value);
    }

    [Fact]
    public async Task Named_health_checks_are_individually_addressable()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddKafkaProducerHealthCheck("orders");
        services.AddKafkaConsumerHealthCheck("billing");
        await using var provider = services.BuildServiceProvider();
        var registry = provider.GetRequiredService<KafkaHealthRegistry>();
        registry.GetProducer("orders");
        var consumer = registry.GetConsumer("billing");
        consumer.MarkStarted();
        consumer.MarkPoll();
        consumer.Assign(new[] { new TopicPartition("billing", 0) });

        var report = await provider.GetRequiredService<HealthCheckService>().CheckHealthAsync(
            registration => registration.Name is "kafka_producer_orders" or "kafka_consumer_billing");

        Assert.Equal(HealthStatus.Unhealthy, report.Status);
        Assert.Equal(2, report.Entries.Count);
    }

    [Fact]
    public async Task Default_health_check_names_encode_arbitrary_logical_names_without_collisions()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddKafkaProducerHealthCheck("orders/eu west");
        services.AddKafkaProducerHealthCheck("orders eu/west");
        services.AddKafkaProducerHealthCheck("orders~002F");
        await using var provider = services.BuildServiceProvider();
        var registry = provider.GetRequiredService<KafkaHealthRegistry>();
        registry.GetProducer("orders/eu west");
        registry.GetProducer("orders eu/west");
        registry.GetProducer("orders~002F");

        var report = await provider.GetRequiredService<HealthCheckService>().CheckHealthAsync(
            registration => registration.Name.StartsWith("kafka_producer_orders", StringComparison.Ordinal));

        Assert.Equal(HealthStatus.Unhealthy, report.Status);
        Assert.Contains("kafka_producer_orders~002Feu~0020west", report.Entries.Keys);
        Assert.Contains("kafka_producer_orders~0020eu~002Fwest", report.Entries.Keys);
        Assert.Contains("kafka_producer_orders~007E002F", report.Entries.Keys);
    }

    private static IReadOnlyList<ConsumeResult<string, string>> Batch() =>
        Enumerable.Range(0, 3)
            .SelectMany(offset => new[] { Message(0, offset), Message(1, offset) })
            .ToArray();

    private static ConsumeResult<string, string> Message(int partition, long offset) => new()
    {
        Topic = "orders",
        Partition = new Partition(partition),
        Offset = new Offset(offset),
        Message = new Message<string, string> { Key = "key", Value = "value" },
    };

    private sealed record Payload(string Id, decimal Amount);

    private sealed class PassThroughRetryPolicy : IRetryPolicy<string, string>
    {
        public Task ExecuteAsync(
            ConsumeResult<string, string> message,
            Func<ConsumeResult<string, string>, CancellationToken, Task> handler,
            CancellationToken cancellationToken) => handler(message, cancellationToken);
    }

    private sealed class RecordingProducer : IKafkaProducer<string, string>
    {
        public List<string> Calls { get; } = new();

        public ValueTask ProduceAsync(string topic, string? key, string value, CancellationToken cancellationToken = default)
        {
            Calls.Add($"enqueue:{topic}");
            return ValueTask.CompletedTask;
        }

        public Task<DeliveryResult<string, string>> ProduceAndWaitForDeliveryAsync(
            string topic,
            string? key,
            string value,
            CancellationToken cancellationToken = default)
        {
            Calls.Add($"delivery:{topic}");
            return Task.FromResult<DeliveryResult<string, string>>(null!);
        }

        public void Flush(TimeSpan timeout) { }
        public ProducerMetricsSnapshot GetMetrics() => default;
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class RecordingNullableDeserializer : IKafkaNullableDeserializer<string?>
    {
        public List<bool> NullFlags { get; } = new();

        public string? Deserialize(ReadOnlySpan<byte> payload)
        {
            throw new InvalidOperationException("The nullable-aware overload should be used.");
        }

        public string? Deserialize(ReadOnlySpan<byte> payload, bool isNull)
        {
            NullFlags.Add(isNull);
            return isNull ? null : payload.IsEmpty ? "empty" : "value";
        }
    }

    private sealed class RecordingLegacyDeserializer : IKafkaDeserializer<string?>
    {
        public int Calls { get; private set; }

        public string? Deserialize(ReadOnlySpan<byte> payload)
        {
            Calls++;
            return "value";
        }
    }

    private sealed class TombstoneSerializer : IKafkaNullableSerializer<string?>
    {
        public byte[]? SerializeNullable(string? value) =>
            value is null ? null : System.Text.Encoding.UTF8.GetBytes(value);
    }
}

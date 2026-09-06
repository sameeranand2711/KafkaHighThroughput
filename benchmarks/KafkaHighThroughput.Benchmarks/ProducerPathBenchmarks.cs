using BenchmarkDotNet.Attributes;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using KafkaHighThroughput.Producer.Abstractions;
using KafkaHighThroughput.Producer.Configuration;
using KafkaHighThroughput.Producer.Internal;
using Microsoft.Extensions.Logging.Abstractions;
using Testcontainers.Kafka;

namespace KafkaHighThroughput.Benchmarks;

[MemoryDiagnoser]
[BenchmarkCategory("ApiOverhead")]
public class ProducerApiOverheadBenchmarks
{
    private readonly IKafkaProducer<string, string> _producer = new CompletedProducer();

    [Benchmark(Baseline = true)]
    public ValueTask EnqueueOnlyProducerPath() =>
        _producer.ProduceAsync("benchmark", "key", "value");

    [Benchmark]
    public Task<DeliveryResult<string, string>> DeliveryAwareProducerPath() =>
        _producer.ProduceAndWaitForDeliveryAsync("benchmark", "key", "value");

    private sealed class CompletedProducer : IKafkaProducer<string, string>
    {
        private static readonly Task<DeliveryResult<string, string>> CompletedDelivery =
            Task.FromResult<DeliveryResult<string, string>>(null!);

        public ValueTask ProduceAsync(string topic, string? key, string value, CancellationToken cancellationToken = default) =>
            ValueTask.CompletedTask;

        public Task<DeliveryResult<string, string>> ProduceAndWaitForDeliveryAsync(
            string topic,
            string? key,
            string value,
            CancellationToken cancellationToken = default) => CompletedDelivery;

        public void Flush(TimeSpan timeout) { }
        public ProducerMetricsSnapshot GetMetrics() => default;
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
}

[MemoryDiagnoser]
[BenchmarkCategory("RealKafka")]
public class KafkaProducerDispatcherBenchmarks
{
    private KafkaProducerDispatcher<string, string> _dispatcher = null!;
    private KafkaContainer? _container;
    private string _topic = null!;
    private string _value = null!;

    [Params(128, 1024)]
    public int PayloadBytes { get; set; }

    [GlobalSetup]
    public async Task Setup()
    {
        var bootstrapServers = Environment.GetEnvironmentVariable("KAFKA_BENCHMARK_BOOTSTRAP_SERVERS");
        if (string.IsNullOrWhiteSpace(bootstrapServers))
        {
            if (!string.Equals(
                    Environment.GetEnvironmentVariable("KAFKA_BENCHMARK_USE_TESTCONTAINER"),
                    "1",
                    StringComparison.Ordinal))
            {
                throw new InvalidOperationException(
                    "Set KAFKA_BENCHMARK_BOOTSTRAP_SERVERS for an external broker, or " +
                    "KAFKA_BENCHMARK_USE_TESTCONTAINER=1 for the repeatable local setup.");
            }

            _container = new KafkaBuilder("confluentinc/cp-kafka:7.5.12").Build();
            await _container.StartAsync();
            bootstrapServers = _container.GetBootstrapAddress();
        }

        _topic = $"kht-benchmark-{Guid.NewGuid():N}";
        _value = new string('x', PayloadBytes);

        using (var admin = new AdminClientBuilder(new AdminClientConfig
        {
            BootstrapServers = bootstrapServers,
        }).Build())
        {
            await admin.CreateTopicsAsync(new[]
            {
                new TopicSpecification
                {
                    Name = _topic,
                    NumPartitions = 8,
                    ReplicationFactor = 1,
                },
            });
        }

        _dispatcher = new KafkaProducerDispatcher<string, string>(
            new KafkaProducerSettings
            {
                ProducerConfig = new ProducerConfig
                {
                    BootstrapServers = bootstrapServers,
                    Acks = Acks.All,
                    EnableIdempotence = true,
                    LingerMs = 10,
                    CompressionType = CompressionType.Lz4,
                },
                ChannelCapacity = 100_000,
            },
            NullProducerMetrics.Instance,
            NullLoggerFactory.Instance,
            producerName: "benchmark");

        await _dispatcher.ProduceAndWaitForDeliveryAsync(_topic, "warmup", _value);
    }

    [Benchmark(Description = "Dispatcher enqueue acknowledgement")]
    public ValueTask DispatcherEnqueueAcknowledgement() =>
        _dispatcher.ProduceAsync(_topic, "key", _value);

    [Benchmark(Description = "Dispatcher broker delivery acknowledgement")]
    public Task<DeliveryResult<string, string>> DispatcherBrokerDeliveryAcknowledgement() =>
        _dispatcher.ProduceAndWaitForDeliveryAsync(_topic, "key", _value);

    [GlobalCleanup]
    public async Task Cleanup()
    {
        try
        {
            if (_dispatcher is not null)
                await _dispatcher.DisposeAsync();
        }
        finally
        {
            if (_container is not null)
                await _container.DisposeAsync();
        }
    }
}

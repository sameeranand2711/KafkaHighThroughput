using BenchmarkDotNet.Attributes;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using KafkaHighThroughput.Consumer.Abstractions;
using KafkaHighThroughput.Hosting.Abstractions;
using KafkaHighThroughput.Hosting.Health;
using KafkaHighThroughput.Hosting.Internal;
using Microsoft.Extensions.Logging.Abstractions;
using Testcontainers.Kafka;

namespace KafkaHighThroughput.Benchmarks;

/// <summary>
/// Measures the real, isolated transactional engine against Kafka. Each operation begins
/// one transaction, delivery-confirms 100 output records, sends the input offsets, and
/// commits. Consumer polling and application transformation cost are intentionally excluded.
/// </summary>
[MemoryDiagnoser]
[BenchmarkCategory("RealKafka", "Transactional")]
public class KafkaTransactionalBatchBenchmarks
{
    private const int BatchSize = 100;
    private KafkaContainer? _container;
    private ITransactionalKafkaSession<string, string, string, string> _session = null!;
    private TransactionalBatchExecutor<string, string, string, string> _executor = null!;
    private IReadOnlyList<ConsumeResult<string, string>> _batch = null!;
    private string _outputTopic = null!;
    private string _outputValue = null!;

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

        var inputTopic = $"kht-txn-benchmark-in-{Guid.NewGuid():N}";
        _outputTopic = $"kht-txn-benchmark-out-{Guid.NewGuid():N}";
        _outputValue = new string('x', PayloadBytes);

        using (var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = bootstrapServers }).Build())
        {
            await admin.CreateTopicsAsync(new[]
            {
                new TopicSpecification { Name = inputTopic, NumPartitions = 8, ReplicationFactor = 1 },
                new TopicSpecification { Name = _outputTopic, NumPartitions = 8, ReplicationFactor = 1 },
            });
        }

        using (var seedProducer = new ProducerBuilder<string, string>(new ProducerConfig
        {
            BootstrapServers = bootstrapServers,
            Acks = Acks.All,
        }).Build())
        {
            await Task.WhenAll(Enumerable.Range(0, BatchSize).Select(index =>
                seedProducer.ProduceAsync(
                    inputTopic,
                    new Message<string, string> { Key = index.ToString(), Value = "input" })));
        }

        var consumerConfig = new ConsumerConfig
        {
            BootstrapServers = bootstrapServers,
            GroupId = $"kht-txn-benchmark-{Guid.NewGuid():N}",
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = false,
            EnableAutoOffsetStore = false,
        };
        _session = new TransactionalKafkaSessionFactory(NullLoggerFactory.Instance)
            .Create<string, string, string, string>(
                consumerConfig,
                $"kht-txn-benchmark-{Guid.NewGuid():N}",
                TimeSpan.FromSeconds(30),
                new KafkaConsumerHealthState("transactional-benchmark"),
                null,
                null,
                null,
                null);
        _session.Subscribe(new[] { inputTopic });
        _session.InitTransactions(TimeSpan.FromSeconds(30));

        var batch = new List<ConsumeResult<string, string>>(BatchSize);
        var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(30);
        while (batch.Count < BatchSize && DateTime.UtcNow < deadline)
        {
            var message = _session.Consume(TimeSpan.FromMilliseconds(200));
            if (message is not null && !message.IsPartitionEOF)
                batch.Add(message);
        }
        if (batch.Count != BatchSize)
            throw new TimeoutException($"Consumed {batch.Count} of {BatchSize} benchmark input records.");
        _batch = batch;

        _executor = new TransactionalBatchExecutor<string, string, string, string>(
            _session,
            TimeSpan.FromSeconds(30),
            retryMaxAttempts: 1,
            retryInitialDelay: TimeSpan.Zero,
            PoisonMessageBehavior.StopConsumer,
            BatchProcessingMode.Parallel,
            maxDegreeOfParallelism: 16,
            abortOnCancellation: true);

        await CommitTransactionalBatch();
    }

    [Benchmark(Description = "100-record transactional output and offset commit")]
    public Task CommitTransactionalBatch() =>
        _executor.ExecuteAsync(
            _batch,
            (message, transaction, cancellationToken) =>
                transaction.ProduceAsync(_outputTopic, message.Message.Key, _outputValue, cancellationToken),
            static (_, _, _, _) => Task.CompletedTask,
            CancellationToken.None);

    [GlobalCleanup]
    public async Task Cleanup()
    {
        try
        {
            if (_session is not null)
            {
                _session.Close();
                _session.Dispose();
            }
        }
        finally
        {
            if (_container is not null)
                await _container.DisposeAsync();
        }
    }
}

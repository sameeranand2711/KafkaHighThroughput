using Confluent.Kafka;
using KafkaHighThroughput.Hosting.Health;
using KafkaHighThroughput.Serialization;
using KafkaHighThroughput.Serialization.Internal;
using Microsoft.Extensions.Logging;

namespace KafkaHighThroughput.Hosting.Internal;

internal interface ITransactionalKafkaSession<TInputKey, TInputValue, TOutputKey, TOutputValue> : IDisposable
{
    int AssignmentGeneration { get; }
    IReadOnlyList<TopicPartition> Assignment { get; }
    void Subscribe(IEnumerable<string> topics);
    ConsumeResult<TInputKey, TInputValue>? Consume(TimeSpan timeout);
    void InitTransactions(TimeSpan timeout);
    void BeginTransaction();
    Task<DeliveryResult<TOutputKey, TOutputValue>> ProduceAsync(
        string topic,
        Message<TOutputKey, TOutputValue> message,
        CancellationToken cancellationToken);
    void SendOffsetsToTransaction(IReadOnlyList<TopicPartitionOffset> offsets, TimeSpan timeout);
    void CommitTransaction();
    void AbortTransaction();
    void Close();
}

internal sealed class TransactionalKafkaSessionFactory
{
    private static readonly HashSet<string> ConsumerOnlyConfigKeys = new(StringComparer.OrdinalIgnoreCase)
    {
        "auto.offset.reset",
        "check.crcs",
        "enable.auto.commit",
        "enable.auto.offset.store",
        "enable.partition.eof",
        "fetch.error.backoff.ms",
        "fetch.max.bytes",
        "fetch.min.bytes",
        "fetch.wait.max.ms",
        "group.id",
        "group.instance.id",
        "heartbeat.interval.ms",
        "isolation.level",
        "max.partition.fetch.bytes",
        "max.poll.interval.ms",
        "partition.assignment.strategy",
        "queued.max.messages.kbytes",
        "queued.min.messages",
        "session.timeout.ms",
    };

    private readonly ILoggerFactory _loggerFactory;

    public TransactionalKafkaSessionFactory(ILoggerFactory loggerFactory) => _loggerFactory = loggerFactory;

    public ITransactionalKafkaSession<TInputKey, TInputValue, TOutputKey, TOutputValue> Create<
        TInputKey,
        TInputValue,
        TOutputKey,
        TOutputValue>(
        ConsumerConfig sourceConfig,
        string transactionalId,
        TimeSpan transactionTimeout,
        KafkaConsumerHealthState healthState,
        IKafkaDeserializer<TInputKey>? keyDeserializer,
        IKafkaDeserializer<TInputValue>? valueDeserializer,
        IKafkaSerializer<TOutputKey>? keySerializer,
        IKafkaSerializer<TOutputValue>? valueSerializer)
    {
        KafkaCodecSupport.RequireDeserializer(keyDeserializer, "input key");
        KafkaCodecSupport.RequireDeserializer(valueDeserializer, "input value");
        KafkaCodecSupport.RequireSerializer(keySerializer, "output key");
        KafkaCodecSupport.RequireSerializer(valueSerializer, "output value");

        var consumerConfig = new ConsumerConfig(sourceConfig.ToDictionary(static pair => pair.Key, static pair => pair.Value))
        {
            EnableAutoCommit = false,
            EnableAutoOffsetStore = false,
            IsolationLevel = IsolationLevel.ReadCommitted,
        };

        var producerConfig = new ProducerConfig(sourceConfig
            .Where(static pair => !ConsumerOnlyConfigKeys.Contains(pair.Key))
            .ToDictionary(static pair => pair.Key, static pair => pair.Value))
        {
            TransactionalId = transactionalId,
            TransactionTimeoutMs = checked((int)transactionTimeout.TotalMilliseconds),
            EnableIdempotence = true,
            Acks = Acks.All,
        };

        return new TransactionalKafkaSession<TInputKey, TInputValue, TOutputKey, TOutputValue>(
            consumerConfig,
            producerConfig,
            healthState,
            _loggerFactory,
            keyDeserializer,
            valueDeserializer,
            keySerializer,
            valueSerializer);
    }
}

internal sealed class TransactionalKafkaSession<TInputKey, TInputValue, TOutputKey, TOutputValue> :
    ITransactionalKafkaSession<TInputKey, TInputValue, TOutputKey, TOutputValue>
{
    private readonly IConsumer<TInputKey, TInputValue> _consumer;
    private readonly IProducer<TOutputKey, TOutputValue> _producer;
    private int _assignmentGeneration;

    public TransactionalKafkaSession(
        ConsumerConfig consumerConfig,
        ProducerConfig producerConfig,
        KafkaConsumerHealthState healthState,
        ILoggerFactory loggerFactory,
        IKafkaDeserializer<TInputKey>? keyDeserializer,
        IKafkaDeserializer<TInputValue>? valueDeserializer,
        IKafkaSerializer<TOutputKey>? keySerializer,
        IKafkaSerializer<TOutputValue>? valueSerializer)
    {
        var consumerLogger = loggerFactory.CreateLogger("KafkaHighThroughput.TransactionalConsumer");
        var consumerBuilder = new ConsumerBuilder<TInputKey, TInputValue>(consumerConfig)
            .SetPartitionsAssignedHandler((_, partitions) =>
            {
                Interlocked.Increment(ref _assignmentGeneration);
                healthState.Assign(partitions);
            })
            .SetPartitionsRevokedHandler((_, partitions) =>
            {
                Interlocked.Increment(ref _assignmentGeneration);
                healthState.Revoke(partitions.Select(static partition => partition.TopicPartition));
            })
            .SetPartitionsLostHandler((_, partitions) =>
            {
                Interlocked.Increment(ref _assignmentGeneration);
                healthState.Revoke(partitions.Select(static partition => partition.TopicPartition));
            })
            .SetErrorHandler((_, error) =>
            {
                consumerLogger.LogError("Transactional consumer error: {Reason} (fatal={Fatal})", error.Reason, error.IsFatal);
                if (error.IsFatal)
                    healthState.MarkFatal(new KafkaException(error));
            });

        if (keyDeserializer is not null)
            consumerBuilder.SetKeyDeserializer(new KafkaDeserializerAdapter<TInputKey>(keyDeserializer));
        if (valueDeserializer is not null)
            consumerBuilder.SetValueDeserializer(new KafkaDeserializerAdapter<TInputValue>(valueDeserializer));
        _consumer = consumerBuilder.Build();

        var producerLogger = loggerFactory.CreateLogger("KafkaHighThroughput.TransactionalProducer");
        var producerBuilder = new ProducerBuilder<TOutputKey, TOutputValue>(producerConfig)
            .SetErrorHandler((_, error) =>
            {
                producerLogger.LogError("Transactional producer error: {Reason} (fatal={Fatal})", error.Reason, error.IsFatal);
                if (error.IsFatal)
                    healthState.MarkFatal(new KafkaException(error));
            });

        if (keySerializer is not null)
            producerBuilder.SetKeySerializer(new KafkaSerializerAdapter<TOutputKey>(keySerializer));
        if (valueSerializer is not null)
            producerBuilder.SetValueSerializer(new KafkaSerializerAdapter<TOutputValue>(valueSerializer));
        _producer = producerBuilder.Build();
    }

    public int AssignmentGeneration => Volatile.Read(ref _assignmentGeneration);
    public IReadOnlyList<TopicPartition> Assignment => _consumer.Assignment;
    public void Subscribe(IEnumerable<string> topics) => _consumer.Subscribe(topics);
    public ConsumeResult<TInputKey, TInputValue>? Consume(TimeSpan timeout) => _consumer.Consume(timeout);
    public void InitTransactions(TimeSpan timeout) => _producer.InitTransactions(timeout);
    public void BeginTransaction() => _producer.BeginTransaction();

    public Task<DeliveryResult<TOutputKey, TOutputValue>> ProduceAsync(
        string topic,
        Message<TOutputKey, TOutputValue> message,
        CancellationToken cancellationToken) =>
        _producer.ProduceAsync(topic, message, cancellationToken);

    public void SendOffsetsToTransaction(IReadOnlyList<TopicPartitionOffset> offsets, TimeSpan timeout) =>
        _producer.SendOffsetsToTransaction(offsets, _consumer.ConsumerGroupMetadata, timeout);

    public void CommitTransaction() => _producer.CommitTransaction();
    public void AbortTransaction() => _producer.AbortTransaction();
    public void Close() => _consumer.Close();

    public void Dispose()
    {
        _consumer.Dispose();
        _producer.Dispose();
    }
}

internal static class KafkaCodecSupport
{
    public static void RequireSerializer<T>(IKafkaSerializer<T>? serializer, string role)
    {
        if (serializer is null && !HasBuiltInSerializer(typeof(T)))
        {
            throw new InvalidOperationException(
                $"Transactional {role} type '{typeof(T).FullName}' has no serializer. " +
                $"Register IKafkaSerializer<{typeof(T).Name}> (for example with AddJsonSerialization<{typeof(T).Name}>()).");
        }
    }

    public static void RequireDeserializer<T>(IKafkaDeserializer<T>? deserializer, string role)
    {
        if (deserializer is null && !HasBuiltInDeserializer(typeof(T)))
        {
            throw new InvalidOperationException(
                $"Transactional {role} type '{typeof(T).FullName}' has no deserializer. " +
                $"Register IKafkaDeserializer<{typeof(T).Name}> (for example with AddJsonSerialization<{typeof(T).Name}>()).");
        }
    }

    private static bool HasBuiltInSerializer(Type type) =>
        type == typeof(string) ||
        type == typeof(byte[]) ||
        type == typeof(int) ||
        type == typeof(long) ||
        type == typeof(float) ||
        type == typeof(double) ||
        type == typeof(Null);

    private static bool HasBuiltInDeserializer(Type type) =>
        HasBuiltInSerializer(type) || type == typeof(Ignore);
}

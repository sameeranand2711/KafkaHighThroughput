using Confluent.Kafka;

namespace KafkaHighThroughput.Producer.Abstractions;

/// <summary>
/// Binds an existing producer to one explicit topic while preserving the distinction between
/// enqueue acknowledgment and broker delivery acknowledgment.
/// </summary>
public sealed class KafkaTopicProducer<TKey, TValue>
{
    private readonly IKafkaProducer<TKey, TValue> _producer;

    internal KafkaTopicProducer(IKafkaProducer<TKey, TValue> producer, string topic)
    {
        _producer = producer;
        Topic = topic;
    }

    /// <summary>The Kafka topic used by every operation on this helper.</summary>
    public string Topic { get; }

    /// <summary>Enqueues a message without waiting for broker delivery.</summary>
    public ValueTask ProduceAsync(TKey? key, TValue value, CancellationToken cancellationToken = default) =>
        _producer.ProduceAsync(Topic, key, value, cancellationToken);

    /// <summary>Produces a message and waits for its broker delivery result.</summary>
    public Task<DeliveryResult<TKey, TValue>> ProduceAndWaitForDeliveryAsync(
        TKey? key,
        TValue value,
        CancellationToken cancellationToken = default) =>
        _producer.ProduceAndWaitForDeliveryAsync(Topic, key, value, cancellationToken);
}

/// <summary>Topic-binding helpers for <see cref="IKafkaProducer{TKey,TValue}"/>.</summary>
public static class KafkaTopicProducerExtensions
{
    /// <summary>Creates a lightweight producer helper bound to <paramref name="topic"/>.</summary>
    public static KafkaTopicProducer<TKey, TValue> ForTopic<TKey, TValue>(
        this IKafkaProducer<TKey, TValue> producer,
        string topic)
    {
        ArgumentNullException.ThrowIfNull(producer);
        ArgumentException.ThrowIfNullOrWhiteSpace(topic);
        return new KafkaTopicProducer<TKey, TValue>(producer, topic);
    }
}

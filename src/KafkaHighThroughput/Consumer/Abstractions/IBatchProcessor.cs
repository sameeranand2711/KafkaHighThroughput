using Confluent.Kafka;

namespace KafkaHighThroughput.Consumer.Abstractions;

/// <summary>
/// Processes a batch using an implementation-defined concurrency and ordering strategy.
/// </summary>
/// <typeparam name="TKey">Kafka message key type.</typeparam>
/// <typeparam name="TValue">Kafka message value type.</typeparam>
public interface IBatchProcessor<TKey, TValue>
{
    /// <summary>
    /// Invokes <paramref name="handler"/> for every record. Implementations call
    /// <paramref name="onAcknowledged"/> only after that record's retry policy completes
    /// normally, including successful continue-after-dead-letter handling.
    /// </summary>
    Task ProcessAsync(
        IReadOnlyList<ConsumeResult<TKey, TValue>> batch,
        Func<ConsumeResult<TKey, TValue>, CancellationToken, Task> handler,
        Action<ConsumeResult<TKey, TValue>> onAcknowledged,
        CancellationToken cancellationToken);
}

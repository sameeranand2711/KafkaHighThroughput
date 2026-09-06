using Confluent.Kafka;

namespace KafkaHighThroughput.Consumer.Abstractions;

/// <summary>
/// Applies retry and terminal poison-message behavior to one consumed record.
/// </summary>
public interface IRetryPolicy<TKey, TValue>
{
    /// <summary>
    /// Executes the handler according to the retry policy. After attempts are exhausted,
    /// the policy handles dead-letter routing and either returns normally or fails the batch.
    /// </summary>
    Task ExecuteAsync(
        ConsumeResult<TKey, TValue> message,
        Func<ConsumeResult<TKey, TValue>, CancellationToken, Task> handler,
        CancellationToken cancellationToken);
}

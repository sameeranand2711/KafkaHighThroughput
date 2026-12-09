using Confluent.Kafka;

namespace KafkaHighThroughput.Hosting.Abstractions;

/// <summary>
/// Handles records for one logical hosted consumer worker. One worker may subscribe to
/// multiple topics and may invoke handlers concurrently according to its processing mode.
/// </summary>
public interface IKafkaTopicConsumer<TKey, TValue>
{
    /// <summary>
    /// Logical name of the consumer worker configuration entry.
    /// </summary>
    string ConsumerName { get; }

    /// <summary>
    /// DI scope lifetime for handler activation. The default creates a fresh scope per
    /// message. Use <see cref="ConsumerConcurrencyScope.PerWorker"/> only when the
    /// consumer and all dependencies are safe for concurrent reuse.
    /// </summary>
    ConsumerConcurrencyScope Scope => ConsumerConcurrencyScope.PerMessage;

    /// <summary>
    /// Handles one consumed record. The worker applies configured concurrency, retries,
    /// poison behavior, and cancellation around this method.
    /// Successful completion permits offset acknowledgement. Await the durable commit of
    /// business effects (and inbox/outbox changes) before returning; propagate failures.
    /// Do not return after merely scheduling work. Effects may replay after a crash or
    /// rebalance, so use durable idempotency. Kafka transactions do not enlist a database.
    /// </summary>
    Task HandleAsync(ConsumeResult<TKey, TValue> message, CancellationToken cancellationToken);
}

/// <summary>See <see cref="IKafkaTopicConsumer{TKey,TValue}.Scope"/>.</summary>
public enum ConsumerConcurrencyScope
{
    /// <summary>
    /// Creates and disposes a DI scope for every handler invocation.
    /// </summary>
    PerMessage,

    /// <summary>
    /// Reuses one DI scope and consumer instance for the worker lifetime. The instance
    /// and its dependencies must support concurrent handler calls.
    /// </summary>
    PerWorker,
}

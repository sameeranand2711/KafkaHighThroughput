using Confluent.Kafka;

namespace KafkaHighThroughput.Hosting.Abstractions;

/// <summary>
/// A publisher whose lifetime is limited to the current consume/process/produce Kafka
/// transaction. Successful calls are delivery-aware, but their records remain invisible
/// to <c>read_committed</c> consumers until the worker atomically commits the transaction.
/// </summary>
/// <remarks>
/// Do not retain this context after a handler method returns. It does not expose native
/// transaction control or offset commits; the hosting engine owns both operations.
/// </remarks>
public interface IKafkaTransactionContext<TKey, TValue>
{
    /// <summary>
    /// Produces one record as part of the current transaction and completes after Kafka
    /// reports delivery. The record is still uncommitted until the whole input batch succeeds.
    /// </summary>
    Task<DeliveryResult<TKey, TValue>> ProduceAsync(
        string topic,
        TKey? key,
        TValue value,
        CancellationToken cancellationToken = default);
}

/// <summary>
/// Handles Kafka input and emits Kafka output in one same-cluster transaction. The worker
/// may invoke a handler more than once after abort/replay; only committed Kafka output and
/// consumed offsets are exactly-once. External effects are not part of the transaction.
/// </summary>
public interface IKafkaTransactionalTopicConsumer<TInputKey, TInputValue, TOutputKey, TOutputValue>
{
    /// <summary>
    /// The logical name of the entry under <c>KafkaConsumerWorkers:Consumers</c> (or the
    /// equivalent custom configuration provider result).
    /// </summary>
    string ConsumerName { get; }

    /// <summary>Handles one input record inside the current Kafka transaction.</summary>
    Task HandleAsync(
        ConsumeResult<TInputKey, TInputValue> message,
        IKafkaTransactionContext<TOutputKey, TOutputValue> transaction,
        CancellationToken cancellationToken);

    /// <summary>
    /// Writes a transactional dead-letter record after normal batch retries are exhausted.
    /// Override this only when the worker is configured with
    /// <c>ContinueAfterDeadLetter</c>. At least one record must be produced through
    /// <paramref name="transaction"/> before this method completes successfully.
    /// </summary>
    Task HandleDeadLetterAsync(
        ConsumeResult<TInputKey, TInputValue> message,
        Exception exception,
        IKafkaTransactionContext<TOutputKey, TOutputValue> transaction,
        CancellationToken cancellationToken) =>
        Task.FromException(new InvalidOperationException(
            "ContinueAfterDeadLetter requires the transactional handler to override " +
            $"{nameof(HandleDeadLetterAsync)} and publish a dead-letter record in the transaction."));
}

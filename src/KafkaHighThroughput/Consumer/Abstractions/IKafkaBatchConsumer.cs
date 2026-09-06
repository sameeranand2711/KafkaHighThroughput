using Confluent.Kafka;

namespace KafkaHighThroughput.Consumer.Abstractions;

/// <summary>
/// Application-facing contract for high-throughput batch Kafka consumption. This is
/// the primary type application code uses when running a consumer directly (as opposed
/// to the Hosting/background-worker layer). Batching, processing, retry, dead-letter,
/// and metrics interfaces remain public customization points.
/// </summary>
public interface IKafkaBatchConsumer<TKey, TValue> : IAsyncDisposable
{
    /// <summary>
    /// Runs the consume-batch-process-commit pipeline until <paramref name="cancellationToken"/>
    /// is cancelled. On graceful cancellation it stops intake, drains work already
    /// accepted by the pipeline, attempts final offset commits, and closes the consumer.
    /// Handler, Kafka, or shutdown failures can still fault the returned task.
    /// </summary>
    /// <param name="messageHandler">
    /// Invoked once per message. Retries (per the configured <see cref="IRetryPolicy{TKey,TValue}"/>)
    /// and parallel/ordered dispatch (per the configured <see cref="IBatchProcessor{TKey,TValue}"/>)
    /// happen around this delegate - it should contain only the actual business logic.
    /// </param>
    /// <param name="cancellationToken">Signals graceful pipeline shutdown.</param>
    Task RunAsync(
        Func<ConsumeResult<TKey, TValue>, CancellationToken, Task> messageHandler,
        CancellationToken cancellationToken);
}

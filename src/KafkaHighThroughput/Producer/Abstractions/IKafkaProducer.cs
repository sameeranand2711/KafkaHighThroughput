namespace KafkaHighThroughput.Producer.Abstractions;

/// <summary>
/// Produces records to one Kafka cluster. An instance may target multiple topics.
/// Hosted applications should normally expose it through a purpose-specific
/// <c>IKafkaProducerClient&lt;TKey,TValue&gt;</c>.
/// </summary>
public interface IKafkaProducer<TKey, TValue> : IAsyncDisposable
{
    /// <summary>
    /// Enqueues a record for asynchronous batched delivery. Completion means the bounded
    /// library channel accepted the record, not that Kafka delivered it. The call waits
    /// for capacity when the channel is full. Use <see cref="ProduceAndWaitForDeliveryAsync"/>
    /// when the caller must observe broker delivery.
    /// </summary>
    ValueTask ProduceAsync(string topic, TKey? key, TValue value, CancellationToken cancellationToken = default);

    /// <summary>
    /// Enqueues a record through the same ordered, bounded path as <see cref="ProduceAsync"/>
    /// and completes with Kafka's delivery result or failure. Cancellation applies while
    /// waiting for channel acceptance; after acceptance, the task reports the definitive
    /// delivery outcome. Delivery-aware calls have higher per-record allocation overhead.
    /// </summary>
    Task<Confluent.Kafka.DeliveryResult<TKey, TValue>> ProduceAndWaitForDeliveryAsync(
        string topic, TKey? key, TValue value, CancellationToken cancellationToken = default);

    /// <summary>
    /// Flushes records already submitted to native producer handles, using one combined
    /// timeout. It does not drain records waiting in the library channel; disposal performs
    /// the complete drain, flush, and handle cleanup sequence.
    /// </summary>
    void Flush(TimeSpan timeout);

    /// <summary>Snapshot of current throughput/error counters. All zeros if metrics are disabled.</summary>
    ProducerMetricsSnapshot GetMetrics();
}

/// <summary>
/// Point-in-time counters for one producer instance. <c>Produced</c> counts records submitted
/// to a Confluent handle, not records merely accepted into the library's enqueue channel.
/// </summary>
public readonly record struct ProducerMetricsSnapshot(long Produced, long Delivered, long Failed);

namespace KafkaHighThroughput.Producer.Abstractions;

/// <summary>
/// Isolated metrics interface so the dispatcher never knows whether metrics are
/// actually being recorded, exported, or disabled. Each named producer (see
/// <see cref="IKafkaProducerProvider"/>) gets its own independent instance of this
/// interface - counters are never shared across producers.
/// </summary>
public interface IProducerMetrics
{
    /// <summary>Records a message submitted to a Confluent producer handle.</summary>
    void RecordProduced();

    /// <summary>Records a broker delivery report with no error.</summary>
    void RecordDelivered();

    /// <summary>Records a failed broker delivery or delivery-aware produce operation.</summary>
    void RecordFailed();

    /// <summary>Returns a point-in-time snapshot of this producer's counters.</summary>
    ProducerMetricsSnapshot Snapshot();
}

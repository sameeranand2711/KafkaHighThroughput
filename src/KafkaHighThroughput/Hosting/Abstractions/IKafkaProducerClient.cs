using KafkaHighThroughput.Producer.Abstractions;
using System.ComponentModel;

namespace KafkaHighThroughput.Hosting.Abstractions;

/// <summary>
/// Defines a typed singleton publishing client for one logical purpose or Kafka cluster.
/// Prefer <see cref="KafkaProducerClientBase{TKey,TValue}"/> so publish methods safely
/// await startup initialization and producer ownership remains framework-managed.
/// </summary>
public interface IKafkaProducerClient<TKey, TValue>
{
    /// <summary>
    /// Logical name of the producer configuration entry.
    /// </summary>
    string ProducerName { get; }

    /// <summary>
    /// Framework-owned callback that supplies the initialized producer. Application code
    /// must not call this method, replace the producer, or dispose it independently.
    /// Direct implementations must handle the possibility that the client is resolved
    /// before this callback runs.
    /// </summary>
    [EditorBrowsable(EditorBrowsableState.Never)]
    void OnInitialized(IKafkaProducer<TKey, TValue> producer);
}

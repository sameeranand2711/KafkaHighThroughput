namespace KafkaHighThroughput.Producer.Abstractions;

/// <summary>
/// Resolves lower-level producers by logical name. Use this when the producer must be
/// selected at runtime; prefer typed producer clients when the purpose is known at compile time.
/// </summary>
public interface IKafkaProducerProvider
{
    /// <summary>
    /// Resolves the named producer for the requested key/value types.
    /// </summary>
    /// <exception cref="InvalidOperationException">No matching named producer is registered.</exception>
    IKafkaProducer<TKey, TValue> GetProducer<TKey, TValue>(string name);
}

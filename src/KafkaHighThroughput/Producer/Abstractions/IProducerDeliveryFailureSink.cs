using Confluent.Kafka;

namespace KafkaHighThroughput.Producer.Abstractions;

/// <summary>Receives asynchronous broker and local delivery failures for accepted records.</summary>
/// <remarks>
/// The sink is held by a singleton producer client and invoked from a background dispatcher;
/// implementations must be thread-safe and should be registered as singletons.
/// Notifications are best effort: the dispatcher uses a bounded queue and logs if an overflowed
/// notification must be dropped rather than blocking librdkafka's delivery callback thread.
/// </remarks>
public interface IProducerDeliveryFailureSink<TKey, TValue>
{
    /// <summary>
    /// Handles one failed accepted record away from librdkafka's callback thread. Implementations
    /// should complete promptly and honor <paramref name="cancellationToken"/>.
    /// </summary>
    ValueTask HandleAsync(
        ProducerDeliveryFailure<TKey, TValue> failure,
        CancellationToken cancellationToken);
}

/// <summary>Immutable details for an asynchronously reported delivery failure.</summary>
public sealed record ProducerDeliveryFailure<TKey, TValue>(
    string Topic,
    Partition Partition,
    TKey? Key,
    TValue? Value,
    Error Error);

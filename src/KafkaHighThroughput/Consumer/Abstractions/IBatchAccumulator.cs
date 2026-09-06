using Confluent.Kafka;

namespace KafkaHighThroughput.Consumer.Abstractions;

/// <summary>
/// Accumulates consumed records and determines when a batch is ready. Implementations
/// are stateful and perform no Kafka I/O.
/// </summary>
public interface IBatchAccumulator<TKey, TValue>
{
    /// <summary>Current number of messages held in the accumulator.</summary>
    int Count { get; }

    /// <summary>Adds a message to the accumulator.</summary>
    void Add(ConsumeResult<TKey, TValue> message);

    /// <summary>
    /// Returns whether the current batch should be flushed.
    /// </summary>
    bool ShouldFlush();

    /// <summary>
    /// Time until <see cref="ShouldFlush"/> may change without another record being added.
    /// Returns <see cref="Timeout.InfiniteTimeSpan"/> when no timed check is required.
    /// </summary>
    TimeSpan TimeUntilNextFlushCheck { get; }

    /// <summary>
    /// Returns the current batch and resets accumulation state. The returned list must
    /// remain valid after new records are added to the accumulator.
    /// </summary>
    IReadOnlyList<ConsumeResult<TKey, TValue>> Drain();
}

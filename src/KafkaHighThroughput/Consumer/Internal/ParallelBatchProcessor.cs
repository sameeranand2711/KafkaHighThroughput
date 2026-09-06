using Confluent.Kafka;
using KafkaHighThroughput.Consumer.Abstractions;

namespace KafkaHighThroughput.Consumer.Internal;

/// <summary>
/// Processes all messages in a batch concurrently with bounded parallelism, using
/// <see cref="Parallel.ForEachAsync{TSource}(IEnumerable{TSource}, ParallelOptions, Func{TSource, CancellationToken, ValueTask})"/>
/// rather than unbounded <c>Task.Run</c> per message (which would exhaust the thread
/// pool at high batch sizes) or sequential processing (which would waste available
/// parallelism). Use when message order does not need to be preserved.
/// </summary>
internal sealed class ParallelBatchProcessor<TKey, TValue> : IBatchProcessor<TKey, TValue>
{
    private readonly int _maxDegreeOfParallelism;
    private readonly IRetryPolicy<TKey, TValue> _retryPolicy;

    public ParallelBatchProcessor(int maxDegreeOfParallelism, IRetryPolicy<TKey, TValue> retryPolicy)
    {
        _maxDegreeOfParallelism = maxDegreeOfParallelism;
        _retryPolicy = retryPolicy;
    }

    public Task ProcessAsync(
        IReadOnlyList<ConsumeResult<TKey, TValue>> batch,
        Func<ConsumeResult<TKey, TValue>, CancellationToken, Task> handler,
        Action<ConsumeResult<TKey, TValue>> onAcknowledged,
        CancellationToken cancellationToken)
    {
        return Parallel.ForEachAsync(
            batch,
            new ParallelOptions { MaxDegreeOfParallelism = _maxDegreeOfParallelism, CancellationToken = cancellationToken },
            async (message, ct) =>
            {
                await _retryPolicy.ExecuteAsync(message, handler, ct);
                // Acknowledge as soon as this specific message is done, not after
                // the whole batch - other messages in the batch may still be
                // in-flight on other tasks. This per-message granularity is what
                // lets a mid-batch revocation commit exactly what's actually
                // finished instead of treating the entire batch as unacknowledged.
                onAcknowledged(message);
            });
    }
}

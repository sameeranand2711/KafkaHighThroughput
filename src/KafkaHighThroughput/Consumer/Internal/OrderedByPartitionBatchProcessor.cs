using Confluent.Kafka;
using KafkaHighThroughput.Consumer.Abstractions;

namespace KafkaHighThroughput.Consumer.Internal;

/// <summary>
/// Processes messages in parallel across partitions, but sequentially within each
/// partition - preserving per-partition (and therefore per-key, if keys are mapped to
/// partitions consistently) ordering while still exploiting cross-partition
/// parallelism. Use when downstream processing depends on message order.
/// </summary>
internal sealed class OrderedByPartitionBatchProcessor<TKey, TValue> : IBatchProcessor<TKey, TValue>
{
    private PartitionBatchBuffers? _cachedBuffers;
    private readonly int _maxDegreeOfParallelism;
    private readonly IRetryPolicy<TKey, TValue> _retryPolicy;

    internal int RetainedPartitionCount => Volatile.Read(ref _cachedBuffers)?.RetainedPartitionCount ?? 0;

    public OrderedByPartitionBatchProcessor(int maxDegreeOfParallelism, IRetryPolicy<TKey, TValue> retryPolicy)
    {
        _maxDegreeOfParallelism = maxDegreeOfParallelism;
        _retryPolicy = retryPolicy;
    }

    public async Task ProcessAsync(
        IReadOnlyList<ConsumeResult<TKey, TValue>> batch,
        Func<ConsumeResult<TKey, TValue>, CancellationToken, Task> handler,
        Action<ConsumeResult<TKey, TValue>> onAcknowledged,
        CancellationToken cancellationToken)
    {
        // Grouping is unavoidable for per-partition sequencing. The dictionary and
        // partition lists are pooled only within this awaited method: they are not
        // returned until Parallel.ForEachAsync completes, so no asynchronous caller
        // can still observe a buffer when another batch rents it.
        // A host invokes this processor sequentially, so the common path reuses one
        // instance-owned buffer without a concurrent collection. Interlocked checkout
        // still makes concurrent external calls safe: a concurrent caller gets its own
        // temporary buffer, and at most one completed buffer is retained.
        var buffers = Interlocked.Exchange(ref _cachedBuffers, null) ?? new PartitionBatchBuffers();

        try
        {
            for (int i = 0; i < batch.Count; i++)
                buffers.Add(batch[i]);

            await Parallel.ForEachAsync(
                buffers.ActivePartitions,
                new ParallelOptions { MaxDegreeOfParallelism = _maxDegreeOfParallelism, CancellationToken = cancellationToken },
                async (partitionMessages, ct) =>
                {
                    foreach (var message in partitionMessages)
                    {
                        await _retryPolicy.ExecuteAsync(message, handler, ct);
                        // Acknowledge each message as it finishes, in partition order -
                        // since this processor guarantees in-order processing within a
                        // partition, acknowledgment order matches processing order here,
                        // which keeps the owner's contiguous-completed-offset tracking
                        // straightforward for this processor specifically.
                        onAcknowledged(message);
                    }
                });
        }
        finally
        {
            buffers.Clear();
            Interlocked.CompareExchange(ref _cachedBuffers, buffers, null);
        }
    }

    private sealed class PartitionBatchBuffers
    {
        private const int MaxRetainedPartitions = 256;
        private readonly Dictionary<TopicPartition, List<ConsumeResult<TKey, TValue>>> _byPartition = new();
        private readonly List<List<ConsumeResult<TKey, TValue>>> _activePartitions = new();

        public IReadOnlyList<List<ConsumeResult<TKey, TValue>>> ActivePartitions => _activePartitions;
        public int RetainedPartitionCount => _byPartition.Count;

        public void Add(ConsumeResult<TKey, TValue> message)
        {
            if (!_byPartition.TryGetValue(message.TopicPartition, out var list))
            {
                list = new List<ConsumeResult<TKey, TValue>>();
                _byPartition[message.TopicPartition] = list;
            }

            if (list.Count == 0)
                _activePartitions.Add(list);
            list.Add(message);
        }

        public void Clear()
        {
            foreach (var list in _activePartitions)
                list.Clear();
            _activePartitions.Clear();

            // Reuse the common steady-state partition set, but do not retain every
            // transient topic/partition ever observed for the lifetime of a worker.
            if (_byPartition.Count > MaxRetainedPartitions)
                _byPartition.Clear();
        }
    }
}

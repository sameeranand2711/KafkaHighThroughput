using Confluent.Kafka;
using KafkaHighThroughput.Producer.Configuration;
using Microsoft.Extensions.Logging;

namespace KafkaHighThroughput.Producer.Internal;

internal interface IProducerHandlePool<TKey, TValue> : IDisposable
{
    Action<DeliveryReport<TKey, TValue>> OnDeliveryReport { get; }
    IProducer<TKey, TValue> Rent(TKey? key);
    IReadOnlyList<IProducer<TKey, TValue>> All { get; }
}

/// <summary>
/// Owns native producers and selects a handle by key when sharding is enabled. Null
/// keys use round-robin selection; non-null keys remain on a deterministic shard.
/// </summary>
internal sealed class ProducerHandlePool<TKey, TValue> : IProducerHandlePool<TKey, TValue>
{
    private readonly IProducer<TKey, TValue>[] _producers;
    private int _roundRobinCounter;

    public int Count => _producers.Length;

    /// <summary>Shared delivery-report callback, passed through to every Produce() call regardless of which shard handled it.</summary>
    public Action<DeliveryReport<TKey, TValue>> OnDeliveryReport { get; }

    /// <param name="onFatalError">
    /// Invoked when a native producer reports a fatal handle error.
    /// </param>
    /// <param name="settings">Producer connection, buffering, and sharding settings.</param>
    /// <param name="onDeliveryReport">Shared callback for message delivery outcomes.</param>
    /// <param name="loggerFactory">Creates the producer handle logger.</param>
    /// <param name="keySerializer">Optional custom Kafka key serializer.</param>
    /// <param name="valueSerializer">Optional custom Kafka value serializer.</param>
    public ProducerHandlePool(
        KafkaProducerSettings settings,
        Action<DeliveryReport<TKey, TValue>> onDeliveryReport,
        ILoggerFactory loggerFactory,
        Action<Error>? onFatalError = null,
        ISerializer<TKey>? keySerializer = null,
        ISerializer<TValue>? valueSerializer = null)
    {
        OnDeliveryReport = onDeliveryReport;

        int count = settings.EnableSharding ? Math.Max(1, settings.ShardCount) : 1;
        _producers = new IProducer<TKey, TValue>[count];

        var logger = loggerFactory.CreateLogger("KafkaHighThroughput.Producer");

        for (int i = 0; i < count; i++)
        {
            int shardIndex = i;
            var builder = new ProducerBuilder<TKey, TValue>(settings.ProducerConfig)
                .SetErrorHandler((_, e) =>
                {
                    logger.LogError(
                        "Producer error (shard {Shard}): {Reason} (fatal={Fatal})", shardIndex, e.Reason, e.IsFatal);

                    if (e.IsFatal)
                        onFatalError?.Invoke(e);
                })
                .SetLogHandler((_, m) =>
                {
                    if (m.Level <= SyslogLevel.Warning)
                        logger.LogWarning("librdkafka (shard {Shard}): {Message}", shardIndex, m.Message);
                });

            if (keySerializer is not null)
                builder.SetKeySerializer(keySerializer);
            if (valueSerializer is not null)
                builder.SetValueSerializer(valueSerializer);

            _producers[i] = builder.Build();
        }
    }

    /// <summary>Deterministic-by-key selection when sharded; always index 0 when not.</summary>
    public IProducer<TKey, TValue> Rent(TKey? key)
    {
        if (_producers.Length == 1)
            return _producers[0];

        int index = key switch
        {
            null => NextRoundRobin(),
            // Unsigned modulo handles every hash value, including int.MinValue.
            _ => (int)((uint)key.GetHashCode() % (uint)_producers.Length),
        };

        return _producers[index];
    }

    /// <summary>Every distinct underlying producer - used by Flush/Dispose.</summary>
    public IReadOnlyList<IProducer<TKey, TValue>> All => _producers;

    private int NextRoundRobin() =>
        (int)((uint)Interlocked.Increment(ref _roundRobinCounter) % (uint)_producers.Length);

    public void Dispose()
    {
        foreach (var producer in _producers)
            producer.Dispose();
    }
}

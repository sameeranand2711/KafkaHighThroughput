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
/// Owns the single native producer handle used to preserve Kafka partition ordering.
/// </summary>
internal sealed class ProducerHandlePool<TKey, TValue> : IProducerHandlePool<TKey, TValue>
{
    private readonly IProducer<TKey, TValue>[] _producers;
    public int Count => _producers.Length;

    /// <summary>Shared delivery-report callback passed to every Produce() call.</summary>
    public Action<DeliveryReport<TKey, TValue>> OnDeliveryReport { get; }

    /// <param name="onFatalError">
    /// Invoked when a native producer reports a fatal handle error.
    /// </param>
    /// <param name="settings">Producer connection and buffering settings.</param>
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
        if (settings.EnableSharding)
            throw new InvalidOperationException(
                "Producer sharding cannot preserve Kafka partition ordering and is not supported.");

        OnDeliveryReport = onDeliveryReport;

        const int count = 1;
        _producers = new IProducer<TKey, TValue>[count];

        var logger = loggerFactory.CreateLogger("KafkaHighThroughput.Producer");

        for (int i = 0; i < count; i++)
        {
            var builder = new ProducerBuilder<TKey, TValue>(settings.ProducerConfig)
                .SetErrorHandler((_, e) =>
                {
                    logger.LogError(
                        "Producer error: {Reason} (fatal={Fatal})", e.Reason, e.IsFatal);

                    if (e.IsFatal)
                        onFatalError?.Invoke(e);
                })
                .SetLogHandler((_, m) =>
                {
                    if (m.Level <= SyslogLevel.Warning)
                        logger.LogWarning("librdkafka: {Message}", m.Message);
                });

            if (keySerializer is not null)
                builder.SetKeySerializer(keySerializer);
            if (valueSerializer is not null)
                builder.SetValueSerializer(valueSerializer);

            _producers[i] = builder.Build();
        }
    }

    /// <summary>Returns the sole ordering-safe producer handle.</summary>
    public IProducer<TKey, TValue> Rent(TKey? key) => _producers[0];

    /// <summary>Every distinct underlying producer - used by Flush/Dispose.</summary>
    public IReadOnlyList<IProducer<TKey, TValue>> All => _producers;

    public void Dispose()
    {
        foreach (var producer in _producers)
            producer.Dispose();
    }
}

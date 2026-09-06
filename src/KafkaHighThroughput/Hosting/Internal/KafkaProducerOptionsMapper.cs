using Confluent.Kafka;
using KafkaHighThroughput.Hosting.Configuration;
using KafkaHighThroughput.Producer.Configuration;

namespace KafkaHighThroughput.Hosting.Internal;

/// <summary>
/// Converts the flat, binding-friendly <see cref="KafkaProducerClientOptions"/> into
/// the library's real <see cref="KafkaProducerSettings"/> - the producer-side mirror
/// of <c>KafkaConsumerOptionsMapper</c>. Isolated in one place so both the
/// appsettings-backed and database-backed config providers can share it instead of
/// duplicating the mapping.
/// </summary>
internal static class KafkaProducerOptionsMapper
{
    public static KafkaProducerSettings ToSettings(KafkaProducerClientOptions options)
    {
        if (string.IsNullOrWhiteSpace(options.BootstrapServers))
            throw new InvalidOperationException($"Producer '{options.Name}': BootstrapServers is required.");

        if (!Enum.TryParse<CompressionType>(options.CompressionType, ignoreCase: true, out var compressionType))
            throw new InvalidOperationException(
                $"Producer '{options.Name}': invalid CompressionType '{options.CompressionType}'.");

        if (!Enum.TryParse<Acks>(options.Acks, ignoreCase: true, out var acks))
            throw new InvalidOperationException($"Producer '{options.Name}': invalid Acks '{options.Acks}'.");

        if (options.EnableIdempotence && acks != Acks.All)
            throw new InvalidOperationException(
                $"Producer '{options.Name}': EnableIdempotence requires Acks.All.");

        if (options.LingerMs < 0)
            throw new InvalidOperationException($"Producer '{options.Name}': LingerMs must not be negative.");
        if (options.BatchSize < 1)
            throw new InvalidOperationException($"Producer '{options.Name}': BatchSize must be at least 1.");
        if (options.QueueBufferingMaxMessages < 1)
            throw new InvalidOperationException($"Producer '{options.Name}': QueueBufferingMaxMessages must be at least 1.");
        if (options.QueueBufferingMaxKbytes < 1)
            throw new InvalidOperationException($"Producer '{options.Name}': QueueBufferingMaxKbytes must be at least 1.");
        if (options.ChannelCapacity < 1)
            throw new InvalidOperationException($"Producer '{options.Name}': ChannelCapacity must be at least 1.");
        if (options.ShardCount < 1)
            throw new InvalidOperationException($"Producer '{options.Name}': ShardCount must be at least 1.");

        return new KafkaProducerSettings
        {
            ProducerConfig = new ProducerConfig
            {
                BootstrapServers = options.BootstrapServers,
                LingerMs = options.LingerMs,
                BatchSize = options.BatchSize,
                CompressionType = compressionType,
                Acks = acks,
                EnableIdempotence = options.EnableIdempotence,
                QueueBufferingMaxMessages = options.QueueBufferingMaxMessages,
                QueueBufferingMaxKbytes = options.QueueBufferingMaxKbytes,
            },
            ChannelCapacity = options.ChannelCapacity,
            EnableSharding = options.EnableSharding,
            ShardCount = options.ShardCount,
            EnableMetrics = options.EnableMetrics,
        };
    }
}

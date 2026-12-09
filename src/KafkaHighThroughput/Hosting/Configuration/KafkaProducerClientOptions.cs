namespace KafkaHighThroughput.Hosting.Configuration;

/// <summary>
/// Plain DTO shaped for clean <c>IConfiguration</c> binding from appsettings.json (or
/// any other .NET configuration provider) - the producer-side mirror of
/// <see cref="KafkaConsumerWorkerOptions"/>. Deliberately flat and primitive-typed
/// rather than using <see cref="Confluent.Kafka.ProducerConfig"/> directly, for the
/// same JSON-binding reasons. Mapped to the library's <c>KafkaProducerSettings</c>
/// internally by <c>KafkaProducerOptionsMapper</c>.
/// </summary>
public sealed class KafkaProducerClientOptions
{
    /// <summary>Logical name for this producer - must match an <c>IKafkaProducerClient.ProducerName</c>.</summary>
    public string Name { get; set; } = string.Empty;

    public string BootstrapServers { get; set; } = string.Empty;

    /// <summary>
    /// Additional native librdkafka producer properties, including SASL and TLS settings.
    /// Properties whose behavior is owned by the library cannot be overridden.
    /// </summary>
    public Dictionary<string, string> ClientProperties { get; set; } =
        new(StringComparer.OrdinalIgnoreCase);

    public int LingerMs { get; set; } = 10;
    public int BatchSize { get; set; } = 1_000_000;

    /// <summary>"None", "Gzip", "Snappy", "Lz4", or "Zstd".</summary>
    public string CompressionType { get; set; } = "Lz4";

    /// <summary>"None", "Leader", or "All".</summary>
    public string Acks { get; set; } = "All";

    public bool EnableIdempotence { get; set; } = true;
    public int QueueBufferingMaxMessages { get; set; } = 100_000;
    public int QueueBufferingMaxKbytes { get; set; } = 262_144; // 256 MB

    /// <summary>
    /// Managed queue capacity. Size it against maximum payload bytes as well as message count.
    /// </summary>
    public int ChannelCapacity { get; set; } = 256;
    /// <summary>
    /// Reserved for compatibility. Enabling sharding is rejected because it cannot preserve
    /// Kafka partition ordering across native producer handles.
    /// </summary>
    public bool EnableSharding { get; set; } = false;
    /// <summary>Reserved for compatibility; sharding is not supported.</summary>
    public int ShardCount { get; set; } = 2;
    public bool EnableMetrics { get; set; } = true;
}

/// <summary>Root options section: a named list of producer client configurations.</summary>
public sealed class KafkaProducerClientsOptions
{
    public const string SectionName = "KafkaProducerClients";

    public List<KafkaProducerClientOptions> Producers { get; set; } = new();
}

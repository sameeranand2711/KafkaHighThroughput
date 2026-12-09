namespace KafkaHighThroughput.Hosting.Configuration;

/// <summary>
/// Plain DTO shaped for clean <c>IConfiguration</c> binding from appsettings.json (or
/// any other .NET configuration provider - environment variables, Key Vault, etc.).
/// Deliberately flat and primitive-typed (ints, strings, milliseconds-as-int) rather
/// than using <see cref="Confluent.Kafka.ConsumerConfig"/> or <see cref="TimeSpan"/>
/// directly, since those don't always bind predictably from JSON. Mapped to the
/// library's <c>KafkaConsumerSettings</c> internally by <c>KafkaConsumerOptionsMapper</c>.
/// </summary>
public sealed class KafkaConsumerWorkerOptions
{
    /// <summary>Logical name for this consumer - must match an <c>IKafkaTopicConsumer.ConsumerName</c>.</summary>
    public string Name { get; set; } = string.Empty;

    public string BootstrapServers { get; set; } = string.Empty;
    public string GroupId { get; set; } = string.Empty;
    public List<string> Topics { get; set; } = new();
    public string AutoOffsetReset { get; set; } = "Earliest";
    public string PartitionAssignmentStrategy { get; set; } = "CooperativeSticky";

    /// <summary>
    /// Additional native librdkafka consumer properties, including SASL and TLS settings.
    /// Properties whose behavior is owned by the library cannot be overridden.
    /// </summary>
    public Dictionary<string, string> ClientProperties { get; set; } =
        new(StringComparer.OrdinalIgnoreCase);

    public int FetchMinBytes { get; set; } = 1_048_576;
    public int FetchWaitMaxMs { get; set; } = 100;
    public int SessionTimeoutMs { get; set; } = 30_000;
    public int MaxPollIntervalMs { get; set; } = 300_000;

    /// <summary>
    /// Managed queue capacity. Size it against maximum payload bytes as well as message count.
    /// </summary>
    public int ChannelCapacity { get; set; } = 512;
    public int BatchMaxSize { get; set; } = 100;
    public int BatchMaxLingerMs { get; set; } = 200;
    public int PollTimeoutMs { get; set; } = 100;

    /// <summary>0 means "default to Environment.ProcessorCount * 2".</summary>
    public int MaxDegreeOfParallelism { get; set; } = 0;

    public int ShutdownDrainTimeoutSeconds { get; set; } = 30;

    /// <summary>
    /// "Graceful" (default) waits for native close during final disposal; "Bounded"
    /// skips native close after draining and can cause duplicate delivery.
    /// </summary>
    public string ShutdownMode { get; set; } = "Graceful";

    /// <summary>"Parallel" (default, unordered) or "OrderedByPartition".</summary>
    public string ProcessingMode { get; set; } = "Parallel";

    public int RetryMaxAttempts { get; set; } = 3;
    public int RetryInitialDelayMs { get; set; } = 100;
    /// <summary>Maximum handler duration in milliseconds; 0 disables the timeout.</summary>
    public int HandlerTimeoutMs { get; set; }

    /// <summary>"StopConsumer" (default) or "ContinueAfterDeadLetter".</summary>
    public string PoisonMessageBehavior { get; set; } = "StopConsumer";
}

/// <summary>Root options section: a named list of consumer worker configurations.</summary>
public sealed class KafkaConsumerWorkersOptions
{
    public const string SectionName = "KafkaConsumerWorkers";

    public List<KafkaConsumerWorkerOptions> Consumers { get; set; } = new();
}

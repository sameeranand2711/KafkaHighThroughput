namespace KafkaHighThroughput.Hosting.Health;

/// <summary>Thresholds used by Kafka producer and consumer health checks.</summary>
public sealed class KafkaHealthCheckOptions
{
    /// <summary>Maximum duration of an active Kafka metadata request.</summary>
    public TimeSpan KafkaRequestTimeout { get; set; } = TimeSpan.FromSeconds(3);

    /// <summary>Duration for which an active connectivity result may be reused.</summary>
    public TimeSpan ConnectivityCacheDuration { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>Maximum acceptable age of the last successful consumer poll.</summary>
    public TimeSpan MaximumPollAge { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>Whether a running consumer with no assigned partitions is reported degraded.</summary>
    public bool RequireConsumerAssignment { get; set; } = true;

    /// <summary>
    /// Optional lag threshold. A consumer whose last observed maximum partition lag exceeds this
    /// value is reported degraded. Null disables lag-based status changes while retaining lag data.
    /// </summary>
    public long? MaximumHealthyLag { get; set; }
}

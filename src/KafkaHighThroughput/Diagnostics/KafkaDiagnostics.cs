using System.Diagnostics;

namespace KafkaHighThroughput.Diagnostics;

/// <summary>Stable instrumentation names for configuring OpenTelemetry listeners.</summary>
public static class KafkaDiagnostics
{
    /// <summary>Name of the library's tracing source.</summary>
    public const string ActivitySourceName = "KafkaHighThroughput";

    /// <summary>Name of the producer meter.</summary>
    public const string ProducerMeterName = "KafkaHighThroughput.Producer";

    /// <summary>Name of the consumer meter.</summary>
    public const string ConsumerMeterName = "KafkaHighThroughput.Consumer";

    /// <summary>Activity source used by producer and consumer operations.</summary>
    public static ActivitySource ActivitySource { get; } = new(ActivitySourceName);
}

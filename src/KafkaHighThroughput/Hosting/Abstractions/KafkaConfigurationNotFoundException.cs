namespace KafkaHighThroughput.Hosting.Abstractions;

/// <summary>
/// Indicates that a named producer or consumer configuration is absent. Composite
/// providers use only this exception to trigger fallback; validation failures remain visible.
/// </summary>
public sealed class KafkaConfigurationNotFoundException : InvalidOperationException
{
    /// <summary>Creates an exception describing the missing named configuration.</summary>
    public KafkaConfigurationNotFoundException(string message) : base(message) { }
}

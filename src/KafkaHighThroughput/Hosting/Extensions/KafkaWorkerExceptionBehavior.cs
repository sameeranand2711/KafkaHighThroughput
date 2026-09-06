namespace KafkaHighThroughput.Hosting.Extensions;

/// <summary>
/// Controls how an unhandled Kafka worker exception affects the host. The worker logs
/// the exception in either mode.
/// </summary>
public enum KafkaWorkerExceptionBehavior
{
    /// <summary>
    /// Logs the failure and stops only the failing worker.
    /// </summary>
    LogOnly,

    /// <summary>
    /// Applies the host-wide <c>BackgroundServiceExceptionBehavior.StopHost</c> policy.
    /// </summary>
    StopHost,
}

namespace KafkaHighThroughput.Consumer.Abstractions;

/// <summary>Controls how a consumer leaves its group when application shutdown reaches its deadline.</summary>
public enum ConsumerShutdownMode
{
    /// <summary>
    /// Prioritizes a clean group leave and final revocation processing. If native
    /// <c>IConsumer.Close()</c> hangs, final disposal waits for it and application
    /// shutdown can exceed <c>ShutdownDrainTimeout</c>.
    /// </summary>
    Graceful = 0,

    /// <summary>
    /// Skips native <c>IConsumer.Close()</c> after draining and disposes the handle
    /// directly, avoiding an uninterruptible group-leave operation. The broker may
    /// retain assignments until the consumer session expires and uncommitted records
    /// can be delivered again after restart. External effects must be idempotent if
    /// duplicate processing is not acceptable.
    /// </summary>
    Bounded = 1,
}

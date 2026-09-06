namespace KafkaHighThroughput.Consumer.Abstractions;

/// <summary>Controls what happens after retries for a poison message are exhausted.</summary>
public enum PoisonMessageBehavior
{
    /// <summary>
    /// Invoke the configured dead-letter handler, then rethrow the processing failure so the
    /// consumer worker stops and the offset is not acknowledged. This is the safe default.
    /// </summary>
    StopConsumer,

    /// <summary>
    /// Invoke the configured dead-letter handler, then consider the message handled so processing
    /// and offset commits can continue. Select this explicitly only when the handler durably records
    /// the failed message or intentional discard is acceptable.
    /// </summary>
    ContinueAfterDeadLetter,
}

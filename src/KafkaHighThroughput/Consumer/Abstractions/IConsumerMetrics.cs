namespace KafkaHighThroughput.Consumer.Abstractions;

/// <summary>
/// Single point of observability for the consumer pipeline. Pipeline coordination
/// reports through this interface rather than maintaining ad-hoc counters, so collection is swappable
/// (no-op, in-memory, OpenTelemetry-backed) without touching pipeline logic.
/// </summary>
public interface IConsumerMetrics
{
    /// <summary>A message was successfully read from Kafka (before processing).</summary>
    void RecordConsumed(int count = 1);

    /// <summary>A message finished processing successfully.</summary>
    void RecordProcessed(int count = 1);

    /// <summary>A message's processing failed after retries were exhausted.</summary>
    void RecordProcessingFailed(int count = 1);

    /// <summary>The size of a batch that was just flushed for processing.</summary>
    void RecordBatchSize(int size);

    /// <summary>Wall-clock time taken to process one full batch.</summary>
    void RecordProcessingLatency(TimeSpan elapsed);

    /// <summary>Wall-clock time taken to commit offsets for one batch.</summary>
    void RecordCommitLatency(TimeSpan elapsed);

    /// <summary>An offset commit call failed.</summary>
    void RecordCommitFailure();

    /// <summary>
    /// Reports current consumer lag for a partition (high watermark - current offset).
    /// Called opportunistically when lag information is available; not every consume
    /// call carries watermark data, so implementations should tolerate sparse calls.
    /// </summary>
    void RecordLag(string topic, int partition, long lag);

    /// <summary>A partition was paused because downstream processing fell behind (see backpressure design in ConsumerOwner).</summary>
    void RecordPartitionPaused(string topic, int partition);

    /// <summary>A previously-paused partition was resumed after its backlog drained.</summary>
    void RecordPartitionResumed(string topic, int partition);

    /// <summary>Current number of messages waiting in the bounded consumer data channel.</summary>
    void RecordQueueDepth(int depth) { }

    /// <summary>A message handler is being retried after a failed attempt.</summary>
    void RecordRetry(string topic) { }

    /// <summary>A poison message was sent to the configured dead-letter handler.</summary>
    void RecordDeadLetter(string topic) { }

    /// <summary>A partition assignment or revocation callback occurred.</summary>
    void RecordRebalance(string kind) { }

    /// <summary>An offset commit completed successfully.</summary>
    void RecordCommitSuccess() { }

    /// <summary>A consumer poll completed without throwing.</summary>
    void RecordPoll() { }
}

namespace KafkaHighThroughput.Consumer.Abstractions;

/// <summary>
/// Processing strategy for the built-in <see cref="IBatchProcessor{TKey,TValue}"/>
/// implementations. Used by both the hosted-worker path
/// (<c>KafkaConsumerWorkerFactory</c>, driven by <c>KafkaConsumerWorkerConfiguration.ProcessingMode</c>)
/// and the lower-level standalone path (<c>AddKafkaBatchConsumer</c>).
/// </summary>
public enum BatchProcessingMode
{
    /// <summary>Unordered, maximally parallel. Use when message order doesn't matter.</summary>
    Parallel,

    /// <summary>Parallel across partitions, sequential within each partition.</summary>
    OrderedByPartition,
}

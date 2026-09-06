using KafkaHighThroughput.Producer.Abstractions;
using KafkaHighThroughput.Diagnostics;
using System.Diagnostics.Metrics;

namespace KafkaHighThroughput.Producer.Internal;

/// <summary>Lock-free counters via Interlocked - safe under high concurrency, negligible overhead.</summary>
internal sealed class ProducerMetrics : IProducerMetrics
{
    private static readonly Meter Meter = new(KafkaDiagnostics.ProducerMeterName);
    private static readonly Counter<long> ProducedCounter = Meter.CreateCounter<long>("kafka.producer.messages_enqueued");
    private static readonly Counter<long> DeliveredCounter = Meter.CreateCounter<long>("kafka.producer.messages_delivered");
    private static readonly Counter<long> FailedCounter = Meter.CreateCounter<long>("kafka.producer.messages_failed");
    private readonly KeyValuePair<string, object?> _producerTag;
    private long _produced;
    private long _delivered;
    private long _failed;

    public ProducerMetrics(string producerName = "default") =>
        _producerTag = new KeyValuePair<string, object?>("producer", producerName);

    public void RecordProduced()
    {
        Interlocked.Increment(ref _produced);
        ProducedCounter.Add(1, _producerTag);
    }

    public void RecordDelivered()
    {
        Interlocked.Increment(ref _delivered);
        DeliveredCounter.Add(1, _producerTag);
    }

    public void RecordFailed()
    {
        Interlocked.Increment(ref _failed);
        FailedCounter.Add(1, _producerTag);
    }

    public ProducerMetricsSnapshot Snapshot() => new(
        Produced: Interlocked.Read(ref _produced),
        Delivered: Interlocked.Read(ref _delivered),
        Failed: Interlocked.Read(ref _failed));
}

/// <summary>Used when EnableMetrics = false. Every call is a no-op - avoids branching in hot paths.</summary>
internal sealed class NullProducerMetrics : IProducerMetrics
{
    public static readonly NullProducerMetrics Instance = new();
    private NullProducerMetrics() { }

    public void RecordProduced() { }
    public void RecordDelivered() { }
    public void RecordFailed() { }
    public ProducerMetricsSnapshot Snapshot() => default;
}

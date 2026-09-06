using Confluent.Kafka;
using KafkaHighThroughput.Producer.Abstractions;
using KafkaHighThroughput.Diagnostics;
using Microsoft.Extensions.Logging;

namespace KafkaHighThroughput.Producer.Internal;

/// <summary>
/// Single source of truth for handling delivery reports. Built once per producer and
/// passed as a delegate to every Produce() call, which also makes it independently
/// unit-testable (construct with a fake IProducerMetrics/ILogger, feed it synthetic
/// DeliveryReport instances).
/// </summary>
internal sealed class DeliveryReportHandler<TKey, TValue>
{
    private readonly IProducerMetrics _metrics;
    private readonly ILogger _logger;
    private readonly AsyncDeliveryFailureDispatcher<TKey, TValue> _failureDispatcher;

    public DeliveryReportHandler(
        IProducerMetrics metrics,
        ILogger logger,
        AsyncDeliveryFailureDispatcher<TKey, TValue> failureDispatcher)
    {
        _metrics = metrics;
        _logger = logger;
        _failureDispatcher = failureDispatcher;
    }

    /// <summary>
    /// Bound as the Action&lt;DeliveryReport&lt;TKey,TValue&gt;&gt; callback to Produce().
    /// Kept allocation-free: no closures over per-message state, just metrics + logging.
    /// </summary>
    public void Handle(DeliveryReport<TKey, TValue> report)
    {
        if (report.Error.Code != ErrorCode.NoError)
        {
            _metrics.RecordFailed();
            _logger.LogWarning(
                KafkaLogEvents.ProducerDeliveryFailed,
                "Delivery failed for topic {Topic} partition {Partition}: {Reason}",
                report.Topic, report.Partition.Value, report.Error.Reason);
            _failureDispatcher.Report(report);
        }
        else
        {
            _metrics.RecordDelivered();
        }
    }
}

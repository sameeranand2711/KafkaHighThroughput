using Confluent.Kafka;
using KafkaHighThroughput.Producer.Abstractions;
using KafkaHighThroughput.Diagnostics;
using Microsoft.Extensions.Logging;
using KafkaHighThroughput.Hosting.Health;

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
    private readonly KafkaProducerHealthState? _healthState;

    public DeliveryReportHandler(
        IProducerMetrics metrics,
        ILogger logger,
        AsyncDeliveryFailureDispatcher<TKey, TValue> failureDispatcher,
        KafkaProducerHealthState? healthState = null)
    {
        _metrics = metrics;
        _logger = logger;
        _failureDispatcher = failureDispatcher;
        _healthState = healthState;
    }

    /// <summary>
    /// Bound as the Action&lt;DeliveryReport&lt;TKey,TValue&gt;&gt; callback to Produce().
    /// Kept allocation-free: no closures over per-message state, just metrics + logging.
    /// </summary>
    public void Handle(DeliveryReport<TKey, TValue> report)
    {
        if (report.Error.Code != ErrorCode.NoError || report.Status != PersistenceStatus.Persisted)
        {
            var error = report.Error.Code != ErrorCode.NoError
                ? report.Error
                : new Error(
                    ErrorCode.Local_Fail,
                    $"Delivery status was '{report.Status}', not 'Persisted'.");
            TryRecordMetric(_metrics.RecordFailed);
            _healthState?.MarkDeliveryFailure(error);
            _logger.LogWarning(
                KafkaLogEvents.ProducerDeliveryFailed,
                "Delivery failed for topic {Topic} partition {Partition}: {Reason}",
                report.Topic, report.Partition.Value, error.Reason);
            _failureDispatcher.Report(report, error);
        }
        else
        {
            TryRecordMetric(_metrics.RecordDelivered);
            _healthState?.MarkDeliverySuccess();
        }
    }

    private void TryRecordMetric(Action record)
    {
        try
        {
            record();
        }
        catch (Exception exception)
        {
            _logger.LogError(
                KafkaLogEvents.ProducerDeliveryFailed,
                exception,
                "Producer metrics implementation threw while recording a delivery outcome");
        }
    }
}

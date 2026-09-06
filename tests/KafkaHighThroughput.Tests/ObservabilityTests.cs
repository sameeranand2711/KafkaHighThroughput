using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using Confluent.Kafka;
using KafkaHighThroughput.Consumer.Abstractions;
using KafkaHighThroughput.Consumer.Internal;
using KafkaHighThroughput.Diagnostics;
using KafkaHighThroughput.Hosting.Extensions;
using KafkaHighThroughput.Hosting.Health;
using KafkaHighThroughput.Producer.Abstractions;
using KafkaHighThroughput.Producer.Internal;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Logging.Abstractions;

namespace KafkaHighThroughput.Tests;

public sealed class ObservabilityTests
{
    [Fact]
    public async Task Handler_timeout_is_reported_as_processing_failure()
    {
        var policy = new ExponentialBackoffRetryPolicy<string, string>(
            1,
            TimeSpan.Zero,
            NullDeadLetterHandler<string, string>.Instance,
            NullConsumerMetrics.Instance,
            NullLogger.Instance,
            handlerTimeout: TimeSpan.FromMilliseconds(25));

        await Assert.ThrowsAsync<TimeoutException>(() => policy.ExecuteAsync(
            Message(0, 1),
            async (_, token) => await Task.Delay(Timeout.InfiniteTimeSpan, token),
            CancellationToken.None));
    }

    [Fact]
    public void Partition_progress_never_commits_past_an_unacknowledged_gap()
    {
        var progress = new PartitionProgress();
        progress.MarkDispatched(new Offset(100));
        progress.MarkDispatched(new Offset(101));
        progress.MarkAcknowledged(new Offset(101));

        Assert.Equal(Offset.Unset, progress.ComputeContiguousCompletedOffset());

        progress.MarkAcknowledged(new Offset(100));
        Assert.Equal(102, progress.ComputeContiguousCompletedOffset().Value);
    }

    [Fact]
    public async Task Async_delivery_failure_sink_runs_off_the_delivery_callback()
    {
        var sink = new RecordingFailureSink();
        await using var dispatcher = new AsyncDeliveryFailureDispatcher<string, string>(sink, NullLogger.Instance);
        var handler = new DeliveryReportHandler<string, string>(
            new ProducerMetrics("test"),
            NullLogger.Instance,
            dispatcher);

        handler.Handle(new DeliveryReport<string, string>
        {
            Topic = "orders",
            Partition = new Partition(2),
            Message = new Message<string, string> { Key = "key", Value = "value" },
            Error = new Error(ErrorCode.Local_MsgTimedOut),
        });

        var failure = await sink.Received.Task.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.Equal("orders", failure.Topic);
        Assert.Equal(2, failure.Partition.Value);
    }

    [Fact]
    public void Producer_metrics_publish_system_diagnostics_counters_with_controlled_tags()
    {
        var measurements = new ConcurrentBag<(string Instrument, long Value, string? Producer)>();
        using var listener = new MeterListener
        {
            InstrumentPublished = (instrument, meterListener) =>
            {
                if (instrument.Meter.Name == KafkaDiagnostics.ProducerMeterName)
                    meterListener.EnableMeasurementEvents(instrument);
            },
        };
        listener.SetMeasurementEventCallback<long>((instrument, value, tags, _) =>
        {
            string? producer = null;
            foreach (var tag in tags)
                if (tag.Key == "producer") producer = tag.Value?.ToString();
            measurements.Add((instrument.Name, value, producer));
        });
        listener.Start();
        var metrics = new ProducerMetrics("orders");

        metrics.RecordProduced();
        metrics.RecordDelivered();
        metrics.RecordFailed();

        Assert.Contains(measurements, item => item.Instrument == "kafka.producer.messages_enqueued" && item.Producer == "orders");
        Assert.Contains(measurements, item => item.Instrument == "kafka.producer.messages_delivered" && item.Producer == "orders");
        Assert.Contains(measurements, item => item.Instrument == "kafka.producer.messages_failed" && item.Producer == "orders");
    }

    [Fact]
    public async Task Consumer_handler_emits_activity_without_message_key_or_value_tags()
    {
        Activity? stopped = null;
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => source.Name == KafkaDiagnostics.ActivitySourceName,
            Sample = static (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllData,
            ActivityStopped = activity => stopped = activity,
        };
        ActivitySource.AddActivityListener(listener);
        var policy = new ExponentialBackoffRetryPolicy<string, string>(
            1,
            TimeSpan.Zero,
            NullDeadLetterHandler<string, string>.Instance,
            NullConsumerMetrics.Instance,
            NullLogger.Instance);

        await policy.ExecuteAsync(Message(3, 42), (_, _) => Task.CompletedTask, CancellationToken.None);

        Assert.NotNull(stopped);
        Assert.Equal("kafka.consume.handle", stopped!.OperationName);
        Assert.DoesNotContain(stopped.Tags, tag => tag.Key.Contains("key", StringComparison.OrdinalIgnoreCase));
        Assert.DoesNotContain(stopped.Tags, tag => tag.Key.Contains("value", StringComparison.OrdinalIgnoreCase));
    }

    [Fact]
    public async Task Standard_health_checks_report_producer_fatal_state()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddHealthChecks();
        services.AddKafkaHighThroughputHealthChecks();
        await using var provider = services.BuildServiceProvider();
        provider.GetRequiredService<KafkaHealthRegistry>()
            .GetProducer("orders")
            .MarkFatal(new InvalidOperationException("fatal"));
        var healthService = provider.GetRequiredService<HealthCheckService>();

        var report = await healthService.CheckHealthAsync(
            registration => registration.Name == "kafka_producers");

        Assert.Equal(HealthStatus.Unhealthy, report.Status);
        Assert.Equal(HealthStatus.Unhealthy, report.Entries["kafka_producers"].Status);
    }

    [Fact]
    public async Task Consumer_health_reports_assignment_poll_age_and_lag()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddHealthChecks();
        services.AddKafkaHighThroughputHealthChecks(options =>
        {
            options.MaximumPollAge = TimeSpan.FromSeconds(10);
            options.MaximumHealthyLag = 5;
        });
        await using var provider = services.BuildServiceProvider();
        var state = provider.GetRequiredService<KafkaHealthRegistry>().GetConsumer("orders");
        state.MarkStarted();
        state.MarkPoll();
        state.Assign(new[] { new TopicPartition("orders", 0) });
        state.RecordLag(new TopicPartition("orders", 0), 10);

        var report = await provider.GetRequiredService<HealthCheckService>().CheckHealthAsync(
            registration => registration.Name == "kafka_consumers");

        Assert.Equal(HealthStatus.Degraded, report.Status);
        var data = report.Entries["kafka_consumers"].Data;
        Assert.Equal(1, data["orders.assigned_partitions"]);
        Assert.Equal(10L, data["orders.maximum_observed_lag"]);
    }

    private static ConsumeResult<string, string> Message(int partition, long offset) => new()
    {
        Topic = "orders",
        Partition = new Partition(partition),
        Offset = new Offset(offset),
        Message = new Message<string, string> { Key = "secret-key", Value = "secret-value" },
    };

    private sealed class RecordingFailureSink : IProducerDeliveryFailureSink<string, string>
    {
        public TaskCompletionSource<ProducerDeliveryFailure<string, string>> Received { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public ValueTask HandleAsync(
            ProducerDeliveryFailure<string, string> failure,
            CancellationToken cancellationToken)
        {
            Received.TrySetResult(failure);
            return ValueTask.CompletedTask;
        }
    }
}

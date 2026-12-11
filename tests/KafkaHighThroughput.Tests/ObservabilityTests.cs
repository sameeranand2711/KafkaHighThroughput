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
using Microsoft.Extensions.Options;

namespace KafkaHighThroughput.Tests;

public sealed class ObservabilityTests
{
    [Fact]
    public void Low_level_retry_rejects_undefined_poison_behavior()
    {
        Assert.Throws<ArgumentOutOfRangeException>(() => new ExponentialBackoffRetryPolicy<string, string>(
            1, TimeSpan.Zero, NullDeadLetterHandler<string, string>.Instance,
            NullConsumerMetrics.Instance, NullLogger.Instance, (PoisonMessageBehavior)999));
    }

    [Fact]
    public async Task Handler_that_ignores_timeout_cancellation_is_never_retried_concurrently()
    {
        var timeoutObserved = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseHandler = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var attempts = 0;
        var active = 0;
        var maximumActive = 0;
        var policy = new ExponentialBackoffRetryPolicy<string, string>(
            2,
            TimeSpan.Zero,
            NullDeadLetterHandler<string, string>.Instance,
            NullConsumerMetrics.Instance,
            NullLogger.Instance,
            handlerTimeout: TimeSpan.FromMilliseconds(25));

        var execution = policy.ExecuteAsync(
            Message(0, 1),
            async (_, token) =>
            {
                Interlocked.Increment(ref attempts);
                var current = Interlocked.Increment(ref active);
                var observedMaximum = Volatile.Read(ref maximumActive);
                while (current > observedMaximum)
                {
                    var previous = Interlocked.CompareExchange(
                        ref maximumActive,
                        current,
                        observedMaximum);
                    if (previous == observedMaximum)
                        break;
                    observedMaximum = previous;
                }
                using var registration = token.Register(() => timeoutObserved.TrySetResult());
                try
                {
                    await releaseHandler.Task;
                }
                finally
                {
                    Interlocked.Decrement(ref active);
                }
            },
            CancellationToken.None);

        await timeoutObserved.Task.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.False(execution.IsCompleted);
        Assert.Equal(1, attempts);
        Assert.Equal(1, maximumActive);

        releaseHandler.TrySetResult();
        await execution.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.Equal(1, attempts);
        Assert.Equal(1, maximumActive);
    }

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
    public void Every_consumer_metric_carries_the_configured_consumer_identity()
    {
        var measurements = new ConcurrentBag<(string Instrument, string? Consumer)>();
        using var meterFactory = new IsolatedMeterFactory();
        using var listener = new MeterListener
        {
            InstrumentPublished = (instrument, meterListener) =>
            {
                if (ReferenceEquals(instrument.Meter, meterFactory.Meter))
                    meterListener.EnableMeasurementEvents(instrument);
            },
        };
        void Capture(Instrument instrument, ReadOnlySpan<KeyValuePair<string, object?>> tags)
        {
            string? consumer = null;
            foreach (var tag in tags)
                if (tag.Key == "consumer") consumer = tag.Value?.ToString();
            measurements.Add((instrument.Name, consumer));
        }
        listener.SetMeasurementEventCallback<long>((instrument, _, tags, _) => Capture(instrument, tags));
        listener.SetMeasurementEventCallback<int>((instrument, _, tags, _) => Capture(instrument, tags));
        listener.SetMeasurementEventCallback<double>((instrument, _, tags, _) => Capture(instrument, tags));
        listener.Start();
        using var metrics = new DiagnosticsConsumerMetrics(meterFactory, consumerName: "orders");

        metrics.RecordConsumed();
        metrics.RecordProcessed();
        metrics.RecordProcessingFailed();
        metrics.RecordBatchSize(1);
        metrics.RecordProcessingLatency(TimeSpan.FromMilliseconds(1));
        metrics.RecordCommitLatency(TimeSpan.FromMilliseconds(1));
        metrics.RecordCommitFailure();
        metrics.RecordCommitSuccess();
        metrics.RecordPartitionPaused("orders", 0);
        metrics.RecordPartitionResumed("orders", 0);
        metrics.RecordRetry("orders");
        metrics.RecordDeadLetter("orders");
        metrics.RecordRebalance("assigned");
        metrics.RecordQueueDepth(1);
        metrics.RecordPoll();
        metrics.RecordLag("orders", 0, 1);
        listener.RecordObservableInstruments();

        Assert.NotEmpty(measurements);
        Assert.All(measurements, measurement => Assert.Equal("orders", measurement.Consumer));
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

        var result = KafkaConsumerHealthCheck.Evaluate(
            provider.GetRequiredService<KafkaHealthRegistry>().ConsumerSnapshots,
            new KafkaHealthCheckOptions { MaximumHealthyLag = 5 });

        Assert.Equal(HealthStatus.Degraded, result.Status);
        var data = result.Data;
        Assert.Equal(1, data["orders.assigned_partitions"]);
        Assert.Equal(10L, data["orders.maximum_observed_lag"]);
    }

    [Fact]
    public void Consumer_health_is_unhealthy_after_a_registered_worker_stops()
    {
        var registry = new KafkaHealthRegistry();
        var state = registry.GetConsumer("orders");
        state.MarkStarted();
        state.MarkPoll();
        state.MarkStopped();

        var result = KafkaConsumerHealthCheck.Evaluate(
            registry.ConsumerSnapshots,
            new KafkaHealthCheckOptions());

        Assert.Equal(HealthStatus.Unhealthy, result.Status);
        registry.Dispose();
    }

    [Fact]
    public async Task Readiness_is_unhealthy_when_active_kafka_probe_fails()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddKafkaHighThroughputHealthChecks(options =>
        {
            options.KafkaRequestTimeout = TimeSpan.FromMilliseconds(50);
            options.ConnectivityCacheDuration = TimeSpan.FromSeconds(1);
        });
        await using var provider = services.BuildServiceProvider();
        var state = provider.GetRequiredService<KafkaHealthRegistry>().GetProducer("orders");
        state.Configure(new ClientConfig
        {
            BootstrapServers = "127.0.0.1:1",
            SocketTimeoutMs = 50,
        });

        var report = await provider.GetRequiredService<HealthCheckService>().CheckHealthAsync(
            registration => registration.Name == "kafka_producers");

        Assert.Equal(HealthStatus.Unhealthy, report.Status);
    }

    [Fact]
    public async Task Health_probe_options_reject_non_positive_timeouts()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddKafkaHighThroughputHealthChecks(options =>
            options.KafkaRequestTimeout = TimeSpan.Zero);
        await using var provider = services.BuildServiceProvider();

        Assert.Throws<OptionsValidationException>(() =>
            provider.GetRequiredService<IOptions<KafkaHealthCheckOptions>>().Value);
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

    private sealed class IsolatedMeterFactory : IMeterFactory
    {
        public Meter Meter { get; } = new(KafkaDiagnostics.ConsumerMeterName);

        public Meter Create(MeterOptions options) => Meter;

        public void Dispose() => Meter.Dispose();
    }
}

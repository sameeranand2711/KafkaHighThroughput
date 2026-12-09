using System.Reflection;
using Confluent.Kafka;
using KafkaHighThroughput.Producer.Abstractions;
using KafkaHighThroughput.Producer.Configuration;
using KafkaHighThroughput.Producer.Internal;
using Microsoft.Extensions.Logging.Abstractions;

namespace KafkaHighThroughput.Tests;

public sealed class ProducerReliabilityTests
{
    [Fact]
    public async Task Delivery_backpressure_keeps_polling_when_callbacks_need_manual_poll()
    {
        var producer = ProducerProxy.Create();
        var callbacks = new System.Collections.Concurrent.ConcurrentQueue<Action>();
        var firstPoll = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var allowDelivery = 0;
        producer.ProduceHandler = (_, topic, message, callback) => callbacks.Enqueue(() => callback(Success(topic, message)));
        producer.PollHandler = () =>
        {
            if (callbacks.IsEmpty) return;
            if (Volatile.Read(ref allowDelivery) == 0)
                firstPoll.TrySetResult();
            else
                while (callbacks.TryDequeue(out var callback)) callback();
        };
        await using var dispatcher = Dispatcher(new FakePool(producer.Producer), new RecordingMetrics(), channelCapacity: 1);
        var first = dispatcher.ProduceAndWaitForDeliveryAsync("orders", "key", "one");
        await firstPoll.Task.WaitAsync(TimeSpan.FromSeconds(2));
        var second = dispatcher.ProduceAndWaitForDeliveryAsync("orders", "key", "two");
        Volatile.Write(ref allowDelivery, 1);
        await Task.WhenAll(first, second).WaitAsync(TimeSpan.FromSeconds(2));
        Assert.Equal(2, producer.ProduceCount);
    }

    [Fact]
    public async Task Queue_full_retries_the_same_envelope_on_the_same_handle()
    {
        var producer = ProducerProxy.Create();
        producer.ProduceHandler = (attempt, _, _, _) =>
        {
            if (attempt < 3)
                throw QueueFull();

            producer.Accepted.TrySetResult();
        };
        var pool = new FakePool(producer.Producer);
        var metrics = new RecordingMetrics();
        await using var dispatcher = Dispatcher(pool, metrics);

        await dispatcher.ProduceAsync("orders", "order-1", "payload");
        await producer.Accepted.Task.WaitAsync(TimeSpan.FromSeconds(2));

        Assert.Equal(3, producer.ProduceCount);
        Assert.Equal(1, pool.RentCount);
        Assert.Single(producer.Messages.Distinct(ReferenceEqualityComparer.Instance));
        Assert.Equal(1, metrics.Produced);
        Assert.Equal(0, metrics.Failed);
    }

    [Fact]
    public async Task Persistent_queue_full_propagates_bounded_channel_backpressure()
    {
        var producer = ProducerProxy.Create();
        producer.ProduceHandler = (_, _, _, _) => throw QueueFull();
        var pool = new FakePool(producer.Producer);
        await using var dispatcher = Dispatcher(
            pool,
            new RecordingMetrics(),
            channelCapacity: 1,
            drainTimeout: TimeSpan.FromMilliseconds(20));

        await dispatcher.ProduceAsync("orders", "one", "payload");
        await producer.FirstProduce.Task.WaitAsync(TimeSpan.FromSeconds(2));
        await dispatcher.ProduceAsync("orders", "two", "payload");

        using var cancellation = new CancellationTokenSource(TimeSpan.FromMilliseconds(100));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
            await dispatcher.ProduceAsync("orders", "three", "payload", cancellation.Token));

        Assert.True(producer.ProduceCount > 0);
    }

    [Fact]
    public async Task Dispose_cancels_a_saturated_pump_before_flushing_and_disposing_handles()
    {
        var producer = ProducerProxy.Create();
        producer.ProduceHandler = (_, _, _, _) => throw QueueFull();
        var pool = new FakePool(producer.Producer);
        var dispatcher = Dispatcher(pool, new RecordingMetrics(), drainTimeout: TimeSpan.FromMilliseconds(20));

        await dispatcher.ProduceAsync("orders", "one", "payload");
        await producer.FirstProduce.Task.WaitAsync(TimeSpan.FromSeconds(2));
        await dispatcher.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(2));

        Assert.Equal(1, pool.DisposeCount);
        Assert.False(pool.DisposedWhileProducerActive);
        Assert.Equal(new[] { "flush", "dispose" }, producer.LifecycleCalls);
    }

    [Fact]
    public async Task Dispose_still_disposes_pool_when_flush_throws()
    {
        var producer = ProducerProxy.Create();
        producer.FlushHandler = _ => throw new InvalidOperationException("flush failed");
        var pool = new FakePool(producer.Producer);
        var dispatcher = Dispatcher(pool, new RecordingMetrics());

        var exception = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await dispatcher.DisposeAsync());

        Assert.Equal("flush failed", exception.Message);
        Assert.Equal(1, pool.DisposeCount);
        Assert.Equal(new[] { "flush", "dispose" }, producer.LifecycleCalls);
    }

    [Fact]
    public async Task Concurrent_dispose_calls_share_one_cleanup()
    {
        var producer = ProducerProxy.Create();
        var pool = new FakePool(producer.Producer);
        var dispatcher = Dispatcher(pool, new RecordingMetrics());

        var disposals = Enumerable.Range(0, 8)
            .Select(_ => dispatcher.DisposeAsync().AsTask())
            .ToArray();
        await Task.WhenAll(disposals);

        Assert.Equal(1, pool.DisposeCount);
        Assert.Equal(1, producer.DisposeCount);
    }

    [Fact]
    public async Task Dispose_faults_delivery_aware_request_when_callback_remains_outstanding()
    {
        var producer = ProducerProxy.Create();
        producer.ProduceHandler = (_, _, _, _) =>
        {
            producer.DirectProduceStarted.TrySetResult();
        };
        var pool = new FakePool(producer.Producer);
        var dispatcher = Dispatcher(pool, new RecordingMetrics());

        var delivery = dispatcher.ProduceAndWaitForDeliveryAsync("orders", "one", "payload");
        await producer.DirectProduceStarted.Task.WaitAsync(TimeSpan.FromSeconds(2));
        await dispatcher.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(2));
        await Assert.ThrowsAsync<TimeoutException>(() => delivery);

        Assert.Equal(1, pool.DisposeCount);
    }

    [Fact]
    public async Task Delivery_aware_api_cannot_bypass_an_earlier_enqueued_record()
    {
        var producer = ProducerProxy.Create();
        producer.ProduceHandler = (_, topic, message, callback) => callback(new DeliveryReport<string, string>
        {
            Topic = topic,
            Message = message,
            Status = PersistenceStatus.Persisted,
            Error = new Error(ErrorCode.NoError),
        });
        var pool = new FakePool(producer.Producer);
        await using var dispatcher = Dispatcher(pool, new RecordingMetrics());

        await dispatcher.ProduceAsync("orders", "first", "payload");
        await dispatcher.ProduceAndWaitForDeliveryAsync("orders", "second", "payload")
            .WaitAsync(TimeSpan.FromSeconds(2));

        Assert.Equal(new[] { "first", "second" }, producer.Messages.Select(message => message.Key));
    }

    [Fact]
    public async Task Record_failure_is_reported_and_does_not_kill_the_pump()
    {
        var producer = ProducerProxy.Create();
        producer.ProduceHandler = (_, topic, message, callback) =>
        {
            if (message.Key == "bad")
                throw new KafkaException(new Error(ErrorCode.Local_ValueSerialization));

            callback(Success(topic, message));
        };
        var sink = new RecordingFailureSink(1);
        var metrics = new RecordingMetrics();
        await using var dispatcher = Dispatcher(new FakePool(producer.Producer), metrics, failureSink: sink);

        await dispatcher.ProduceAsync("orders", "bad", "payload");
        await sink.ExpectedCountReached.Task.WaitAsync(TimeSpan.FromSeconds(2));
        var delivered = await dispatcher.ProduceAndWaitForDeliveryAsync("orders", "good", "payload")
            .WaitAsync(TimeSpan.FromSeconds(2));

        Assert.Equal(PersistenceStatus.Persisted, delivered.Status);
        Assert.Equal(1, metrics.Failed);
        Assert.Equal(1, metrics.Delivered);
    }

    [Fact]
    public async Task Broker_delivery_failure_reaches_waiting_caller_and_failure_sink()
    {
        var producer = ProducerProxy.Create();
        producer.ProduceHandler = (_, topic, message, callback) => callback(new DeliveryReport<string, string>
        {
            Topic = topic,
            Message = message,
            Status = PersistenceStatus.NotPersisted,
            Error = new Error(ErrorCode.Local_MsgTimedOut),
        });
        var sink = new RecordingFailureSink(1);
        await using var dispatcher = Dispatcher(
            new FakePool(producer.Producer),
            new RecordingMetrics(),
            failureSink: sink);

        await Assert.ThrowsAsync<ProduceException<string, string>>(() =>
            dispatcher.ProduceAndWaitForDeliveryAsync("orders", "key", "payload"));
        await sink.ExpectedCountReached.Task.WaitAsync(TimeSpan.FromSeconds(2));
    }

    [Fact]
    public async Task Five_hundred_kilobyte_payload_preserves_bounded_single_envelope_path()
    {
        var payload = new string('x', 500 * 1024);
        var producer = ProducerProxy.Create();
        producer.ProduceHandler = (_, topic, message, callback) => callback(Success(topic, message));
        await using var dispatcher = Dispatcher(new FakePool(producer.Producer), new RecordingMetrics());

        await dispatcher.ProduceAndWaitForDeliveryAsync("large", "key", payload)
            .WaitAsync(TimeSpan.FromSeconds(2));

        Assert.Same(payload, Assert.Single(producer.Messages).Value);
    }

    [Fact]
    public async Task Delivery_aware_inflight_retention_is_bounded_by_channel_capacity()
    {
        var twoAcceptedByNative = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var producer = ProducerProxy.Create();
        producer.ProduceHandler = (attempt, _, _, _) =>
        {
            if (attempt == 2)
                twoAcceptedByNative.TrySetResult();
        };
        var dispatcher = Dispatcher(
            new FakePool(producer.Producer),
            new RecordingMetrics(),
            channelCapacity: 2,
            drainTimeout: TimeSpan.FromMilliseconds(50));

        var requests = Enumerable.Range(0, 8)
            .Select(index => dispatcher.ProduceAndWaitForDeliveryAsync("orders", index.ToString(), "payload"))
            .ToArray();

        await twoAcceptedByNative.Task.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.Equal(2, producer.ProduceCount);

        await dispatcher.DisposeAsync();
        foreach (var request in requests)
            await Assert.ThrowsAnyAsync<Exception>(() => request);
    }

    [Fact]
    public async Task Queue_full_retries_do_not_leave_false_pending_delivery_failures()
    {
        var producer = ProducerProxy.Create();
        producer.ProduceHandler = (attempt, topic, message, callback) =>
        {
            if (attempt <= 3)
                throw QueueFull();

            callback(Success(topic, message));
        };
        var metrics = new RecordingMetrics();
        var sink = new RecordingFailureSink(1);
        var dispatcher = Dispatcher(new FakePool(producer.Producer), metrics, failureSink: sink);

        var result = await dispatcher.ProduceAndWaitForDeliveryAsync("orders", "key", "payload")
            .WaitAsync(TimeSpan.FromSeconds(2));
        await dispatcher.DisposeAsync();

        Assert.Equal(PersistenceStatus.Persisted, result.Status);
        Assert.Equal(4, producer.ProduceCount);
        Assert.Equal(0, metrics.Failed);
        Assert.False(sink.ExpectedCountReached.Task.IsCompleted);
    }

    [Fact]
    public async Task Throwing_metrics_cannot_strand_a_delivery_aware_caller()
    {
        var producer = ProducerProxy.Create();
        producer.ProduceHandler = (_, topic, message, callback) => callback(Success(topic, message));
        await using var dispatcher = Dispatcher(new FakePool(producer.Producer), new ThrowingMetrics());

        var result = await dispatcher.ProduceAndWaitForDeliveryAsync("orders", "key", "payload")
            .WaitAsync(TimeSpan.FromSeconds(2));

        Assert.Equal(PersistenceStatus.Persisted, result.Status);
    }

    [Fact]
    public async Task Shutdown_cancellation_completes_request_dequeued_after_blocked_produce()
    {
        var producer = ProducerProxy.Create();
        var dispatcher = Dispatcher(new FakePool(producer.Producer), new RecordingMetrics(),
            drainTimeout: TimeSpan.FromMilliseconds(20));
        var cancellation = (CancellationTokenSource)typeof(KafkaProducerDispatcher<string, string>)
            .GetField("_cts", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(dispatcher)!;
        var blocked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        producer.ProduceHandler = (_, topic, message, callback) =>
        {
            if (message.Key == "first")
            {
                blocked.TrySetResult();
                if (!cancellation.Token.WaitHandle.WaitOne(TimeSpan.FromSeconds(5)))
                    throw new TimeoutException("Disposal did not cancel the blocked pump.");
            }
            callback(Success(topic, message));
        };

        await dispatcher.ProduceAsync("orders", "first", "payload");
        await blocked.Task.WaitAsync(TimeSpan.FromSeconds(2));
        var delivery = dispatcher.ProduceAndWaitForDeliveryAsync("orders", "second", "payload");
        await dispatcher.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5));

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => delivery.WaitAsync(TimeSpan.FromSeconds(2)));
        Assert.Equal(1, producer.ProduceCount);
    }

    [Fact]
    public async Task Throwing_failure_metrics_cannot_strand_local_failure_or_stop_the_pump()
    {
        var producer = ProducerProxy.Create();
        var failure = new KafkaException(new Error(ErrorCode.Local_ValueSerialization));
        producer.ProduceHandler = (_, topic, message, callback) =>
        {
            if (message.Key == "bad")
                throw failure;
            callback(Success(topic, message));
        };
        var sink = new RecordingFailureSink(1);
        await using var dispatcher = Dispatcher(new FakePool(producer.Producer), new ThrowingMetrics(),
            failureSink: sink);

        var actual = await Assert.ThrowsAsync<KafkaException>(() =>
            dispatcher.ProduceAndWaitForDeliveryAsync("orders", "bad", "payload")
                .WaitAsync(TimeSpan.FromSeconds(2)));
        Assert.Same(failure, actual);
        await sink.ExpectedCountReached.Task.WaitAsync(TimeSpan.FromSeconds(2));
        var delivered = await dispatcher.ProduceAndWaitForDeliveryAsync("orders", "good", "payload")
            .WaitAsync(TimeSpan.FromSeconds(2));
        Assert.Equal(PersistenceStatus.Persisted, delivered.Status);
    }

    private static KafkaProducerDispatcher<string, string> Dispatcher(
        FakePool pool,
        IProducerMetrics metrics,
        int channelCapacity = 4,
        TimeSpan? drainTimeout = null,
        IProducerDeliveryFailureSink<string, string>? failureSink = null) =>
        new(
            new KafkaProducerSettings
            {
                ProducerConfig = new ProducerConfig { BootstrapServers = "127.0.0.1:1" },
                ChannelCapacity = channelCapacity,
            },
            metrics,
            NullLoggerFactory.Instance,
            deliveryFailureSink: failureSink,
            poolFactory: (deliveryHandler, _) =>
            {
                if (pool is FakePool fakePool)
                    fakePool.SetDeliveryHandler(deliveryHandler);
                return pool;
            },
            pumpDrainTimeout: drainTimeout ?? TimeSpan.FromSeconds(1));

    private static DeliveryReport<string, string> Success(
        string topic,
        Message<string, string> message) => new()
    {
        Topic = topic,
        Message = message,
        Status = PersistenceStatus.Persisted,
        Error = new Error(ErrorCode.NoError),
    };

    private static KafkaException QueueFull() =>
        new(new Error(ErrorCode.Local_QueueFull, "test queue full"));

    private sealed class FakePool : IProducerHandlePool<string, string>
    {
        private readonly IProducer<string, string> _producer;
        private readonly Func<bool> _isProducerActive;
        private int _rentCount;
        private int _disposeCount;

        public FakePool(IProducer<string, string> producer, Func<bool>? isProducerActive = null)
        {
            _producer = producer;
            _isProducerActive = isProducerActive ?? (() => false);
            All = new[] { producer };
        }

        public Action<DeliveryReport<string, string>> OnDeliveryReport { get; private set; } = _ => { };
        public IReadOnlyList<IProducer<string, string>> All { get; }
        public int RentCount => Volatile.Read(ref _rentCount);
        public int DisposeCount => Volatile.Read(ref _disposeCount);
        public bool DisposedWhileProducerActive { get; private set; }

        public void SetDeliveryHandler(Action<DeliveryReport<string, string>> deliveryHandler) =>
            OnDeliveryReport = deliveryHandler;

        public IProducer<string, string> Rent(string? key)
        {
            Interlocked.Increment(ref _rentCount);
            return _producer;
        }

        public void Dispose()
        {
            DisposedWhileProducerActive = _isProducerActive();
            Interlocked.Increment(ref _disposeCount);
            _producer.Dispose();
        }
    }

    private sealed class RecordingMetrics : IProducerMetrics
    {
        private long _produced;
        private long _delivered;
        private long _failed;

        public long Produced => Volatile.Read(ref _produced);
        public long Delivered => Volatile.Read(ref _delivered);
        public long Failed => Volatile.Read(ref _failed);
        public void RecordProduced() => Interlocked.Increment(ref _produced);
        public void RecordDelivered() => Interlocked.Increment(ref _delivered);
        public void RecordFailed() => Interlocked.Increment(ref _failed);
        public ProducerMetricsSnapshot Snapshot() => new(Produced, Volatile.Read(ref _delivered), Failed);
    }

    private sealed class ThrowingMetrics : IProducerMetrics
    {
        public void RecordProduced() { }
        public void RecordDelivered() => throw new InvalidOperationException("metrics failed");
        public void RecordFailed() => throw new InvalidOperationException("metrics failed");
        public ProducerMetricsSnapshot Snapshot() => default;
    }

    private sealed class RecordingFailureSink : IProducerDeliveryFailureSink<string, string>
    {
        private readonly int _expectedCount;
        private int _count;

        public RecordingFailureSink(int expectedCount) => _expectedCount = expectedCount;
        public TaskCompletionSource ExpectedCountReached { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public ValueTask HandleAsync(
            ProducerDeliveryFailure<string, string> failure,
            CancellationToken cancellationToken)
        {
            if (Interlocked.Increment(ref _count) >= _expectedCount)
                ExpectedCountReached.TrySetResult();
            return ValueTask.CompletedTask;
        }
    }

    private class ProducerProxy : DispatchProxy
    {
        private int _produceCount;
        private int _disposeCount;

        public ProducerProxy() { }

        public IProducer<string, string> Producer { get; private set; } = null!;
        public Action<int, string, Message<string, string>, Action<DeliveryReport<string, string>>>? ProduceHandler { get; set; }
        public Func<string, Message<string, string>, CancellationToken, Task<DeliveryResult<string, string>>>? ProduceAsyncHandler { get; set; }
        public Action<TimeSpan>? FlushHandler { get; set; }
        public Action? PollHandler { get; set; }
        public TaskCompletionSource FirstProduce { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource Accepted { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource DirectProduceStarted { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public List<Message<string, string>> Messages { get; } = new();
        public List<string> LifecycleCalls { get; } = new();
        public int ProduceCount => Volatile.Read(ref _produceCount);
        public int DisposeCount => Volatile.Read(ref _disposeCount);

        public static ProducerProxy Create()
        {
            var producer = DispatchProxy.Create<IProducer<string, string>, ProducerProxy>();
            var proxy = (ProducerProxy)(object)producer;
            proxy.Producer = producer;
            return proxy;
        }

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
        {
            switch (targetMethod?.Name)
            {
                case nameof(IProducer<string, string>.Produce):
                {
                    var attempt = Interlocked.Increment(ref _produceCount);
                    var topic = (string)args![0]!;
                    var message = (Message<string, string>)args[1]!;
                    var callback = (Action<DeliveryReport<string, string>>)args[2]!;
                    Messages.Add(message);
                    FirstProduce.TrySetResult();
                    ProduceHandler?.Invoke(attempt, topic, message, callback);
                    return null;
                }
                case nameof(IProducer<string, string>.ProduceAsync):
                    return ProduceAsyncHandler is null
                        ? Task.FromResult(new DeliveryResult<string, string> { Status = PersistenceStatus.Persisted })
                        : ProduceAsyncHandler(
                            (string)args![0]!,
                            (Message<string, string>)args[1]!,
                            (CancellationToken)args[2]!);
                case nameof(IProducer<string, string>.Poll):
                    PollHandler?.Invoke();
                    return 0;
                case nameof(IProducer<string, string>.Flush):
                    LifecycleCalls.Add("flush");
                    FlushHandler?.Invoke((TimeSpan)args![0]!);
                    return 0;
                case nameof(IDisposable.Dispose):
                    LifecycleCalls.Add("dispose");
                    Interlocked.Increment(ref _disposeCount);
                    return null;
                case "get_Name":
                    return "test-producer";
                default:
                    return targetMethod?.ReturnType == typeof(void)
                        ? null
                        : targetMethod?.ReturnType.IsValueType == true
                            ? Activator.CreateInstance(targetMethod.ReturnType)
                            : null;
            }
        }
    }
}

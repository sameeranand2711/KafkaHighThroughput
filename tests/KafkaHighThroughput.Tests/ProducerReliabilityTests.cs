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
    public async Task Queue_full_retries_the_same_envelope_on_the_same_handle()
    {
        var producer = ProducerProxy.Create();
        producer.ProduceHandler = (attempt, _, _) =>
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
        producer.ProduceHandler = (_, _, _) => throw QueueFull();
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
        producer.ProduceHandler = (_, _, _) => throw QueueFull();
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
    public async Task Dispose_cancels_and_waits_for_delivery_aware_pool_user()
    {
        var producer = ProducerProxy.Create();
        producer.ProduceAsyncHandler = async (_, _, cancellationToken) =>
        {
            Interlocked.Increment(ref producer.ActiveDirectOperations);
            producer.DirectProduceStarted.TrySetResult();
            try
            {
                await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken);
                throw new InvalidOperationException("Unreachable");
            }
            finally
            {
                Interlocked.Decrement(ref producer.ActiveDirectOperations);
            }
        };
        var pool = new FakePool(producer.Producer, () => Volatile.Read(ref producer.ActiveDirectOperations) > 0);
        var dispatcher = Dispatcher(pool, new RecordingMetrics());

        var delivery = dispatcher.ProduceAndWaitForDeliveryAsync("orders", "one", "payload");
        await producer.DirectProduceStarted.Task.WaitAsync(TimeSpan.FromSeconds(2));
        var disposal = dispatcher.DisposeAsync().AsTask();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => delivery);
        await disposal.WaitAsync(TimeSpan.FromSeconds(2));

        Assert.False(pool.DisposedWhileProducerActive);
        Assert.Equal(1, pool.DisposeCount);
    }

    private static KafkaProducerDispatcher<string, string> Dispatcher(
        FakePool pool,
        IProducerMetrics metrics,
        int channelCapacity = 4,
        TimeSpan? drainTimeout = null) =>
        new(
            new KafkaProducerSettings
            {
                ProducerConfig = new ProducerConfig { BootstrapServers = "127.0.0.1:1" },
                ChannelCapacity = channelCapacity,
            },
            metrics,
            NullLoggerFactory.Instance,
            poolFactory: (_, _) => pool,
            pumpDrainTimeout: drainTimeout ?? TimeSpan.FromSeconds(1));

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

        public Action<DeliveryReport<string, string>> OnDeliveryReport { get; } = _ => { };
        public IReadOnlyList<IProducer<string, string>> All { get; }
        public int RentCount => Volatile.Read(ref _rentCount);
        public int DisposeCount => Volatile.Read(ref _disposeCount);
        public bool DisposedWhileProducerActive { get; private set; }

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
        public long Failed => Volatile.Read(ref _failed);
        public void RecordProduced() => Interlocked.Increment(ref _produced);
        public void RecordDelivered() => Interlocked.Increment(ref _delivered);
        public void RecordFailed() => Interlocked.Increment(ref _failed);
        public ProducerMetricsSnapshot Snapshot() => new(Produced, Volatile.Read(ref _delivered), Failed);
    }

    private class ProducerProxy : DispatchProxy
    {
        private int _produceCount;
        private int _disposeCount;

        public ProducerProxy() { }

        public IProducer<string, string> Producer { get; private set; } = null!;
        public Action<int, string, Message<string, string>>? ProduceHandler { get; set; }
        public Func<string, Message<string, string>, CancellationToken, Task<DeliveryResult<string, string>>>? ProduceAsyncHandler { get; set; }
        public Action<TimeSpan>? FlushHandler { get; set; }
        public TaskCompletionSource FirstProduce { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource Accepted { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource DirectProduceStarted { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public List<Message<string, string>> Messages { get; } = new();
        public List<string> LifecycleCalls { get; } = new();
        public int ActiveDirectOperations;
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
                    Messages.Add(message);
                    FirstProduce.TrySetResult();
                    ProduceHandler?.Invoke(attempt, topic, message);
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

using System.Reflection;
using System.Diagnostics;
using System.Threading.Channels;
using Confluent.Kafka;
using KafkaHighThroughput.Consumer.Abstractions;
using KafkaHighThroughput.Consumer.Configuration;
using KafkaHighThroughput.Consumer.Internal;
using KafkaHighThroughput.Producer.Configuration;
using KafkaHighThroughput.Producer.Internal;
using Microsoft.Extensions.Logging.Abstractions;

namespace KafkaHighThroughput.Tests;

public sealed class ShutdownAndLifecycleTests
{
    [Fact]
    public async Task Host_cancellation_drains_an_in_flight_handler_before_returning()
    {
        var handlerStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseHandler = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var committer = new RecordingCommitter();

        await using var host = Host(
            writer => new DelegateOwner(writer, async (owner, cancellationToken) =>
            {
                Assert.True(owner.Writer.TryWrite(OwnedMessage()));
                await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken);
            }),
            committer);
        using var cancellation = new CancellationTokenSource();

        var runTask = host.RunAsync(async (_, _) =>
        {
            handlerStarted.TrySetResult();
            await releaseHandler.Task;
        }, cancellation.Token);

        await handlerStarted.Task.WaitAsync(TimeSpan.FromSeconds(2));
        cancellation.Cancel();
        await Task.Delay(50);
        Assert.False(runTask.IsCompleted);

        releaseHandler.TrySetResult();
        await runTask.WaitAsync(TimeSpan.FromSeconds(2));

        Assert.Equal(1, committer.CommitCount);
    }

    [Fact]
    public async Task Batch_handler_failure_first_rethrows_the_original_exception()
    {
        var failure = new InvalidOperationException("handler failed");
        var committer = new RecordingCommitter();

        await using var host = Host(
            writer => new DelegateOwner(writer, async (owner, cancellationToken) =>
            {
                Assert.True(owner.Writer.TryWrite(OwnedMessage()));
                await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken);
            }),
            committer);

        var observed = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            host.RunAsync((_, _) => Task.FromException(failure), CancellationToken.None)
                .WaitAsync(TimeSpan.FromSeconds(2)));

        Assert.Same(failure, observed);
        Assert.Equal(0, committer.CommitCount);
    }

    [Fact]
    public async Task Owner_failure_waits_for_in_flight_batch_and_rethrows_original_exception()
    {
        var failure = new InvalidOperationException("owner failed");
        var handlerStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseHandler = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        FaultingOwner? owner = null;
        var committer = new RecordingCommitter();

        var host = new KafkaBatchConsumerHost<string, string>(
            ConsumerSettings(),
            new SizeOrLingerBatchAccumulator<string, string>(1, TimeSpan.FromMinutes(1)),
            new PassThroughProcessor(),
            new NullMetrics(),
            NullLoggerFactory.Instance,
            writer => owner = new FaultingOwner(writer, failure),
            committer);

        var runTask = host.RunAsync(
            async (_, cancellationToken) =>
            {
                handlerStarted.TrySetResult();
                await releaseHandler.Task.WaitAsync(cancellationToken);
            },
            CancellationToken.None);

        await handlerStarted.Task.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.NotNull(owner);
        Assert.False(owner.StartedOnThreadPool);
        Assert.False(runTask.IsCompleted);

        releaseHandler.TrySetResult();

        var observed = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            runTask.WaitAsync(TimeSpan.FromSeconds(2)));
        Assert.Same(failure, observed);
        Assert.Equal(1, committer.CommitCount);
    }

    [Fact]
    public async Task Batch_drain_timeout_cancels_handler_work_and_returns_within_the_budget()
    {
        var handlerStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var handlerCancelled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var settings = ConsumerSettings(
            shutdownDrainTimeout: TimeSpan.FromMilliseconds(100));

        await using var host = Host(
            writer => new DelegateOwner(writer, (owner, _) =>
            {
                Assert.True(owner.Writer.TryWrite(OwnedMessage()));
                return Task.CompletedTask;
            }),
            new RecordingCommitter(),
            settings);

        var stopwatch = Stopwatch.StartNew();
        await host.RunAsync(async (_, cancellationToken) =>
        {
            handlerStarted.TrySetResult();
            try
            {
                await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                handlerCancelled.TrySetResult();
                throw;
            }
        }, CancellationToken.None).WaitAsync(TimeSpan.FromSeconds(2));

        Assert.True(handlerStarted.Task.IsCompleted);
        await handlerCancelled.Task.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.InRange(stopwatch.Elapsed, TimeSpan.FromMilliseconds(75), TimeSpan.FromSeconds(1));
    }

    [Fact]
    public async Task Bounded_shutdown_defers_owned_resource_disposal_until_ignored_handler_finishes()
    {
        var handlerStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseHandler = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var metrics = new DisposableMetrics();
        var settings = ConsumerSettings(
            shutdownDrainTimeout: TimeSpan.FromMilliseconds(50),
            shutdownMode: ConsumerShutdownMode.Bounded);
        var host = new KafkaBatchConsumerHost<string, string>(
            settings,
            new SizeOrLingerBatchAccumulator<string, string>(1, TimeSpan.Zero),
            new PassThroughProcessor(),
            metrics,
            NullLoggerFactory.Instance,
            writer => new DelegateOwner(writer, (owner, _) =>
            {
                Assert.True(owner.Writer.TryWrite(OwnedMessage()));
                return Task.CompletedTask;
            }),
            new RecordingCommitter());

        var runTask = host.RunAsync(async (_, _) =>
        {
            handlerStarted.TrySetResult();
            await releaseHandler.Task;
        }, CancellationToken.None);
        await handlerStarted.Task.WaitAsync(TimeSpan.FromSeconds(2));
        await runTask.WaitAsync(TimeSpan.FromSeconds(2));
        await host.DisposeAsync();

        Assert.Equal(0, metrics.DisposeCount);
        releaseHandler.TrySetResult();
        await metrics.Disposed.Task.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.Equal(1, metrics.DisposeCount);
    }

    [Fact]
    public async Task RunAsync_returns_control_before_a_synchronously_blocking_owner_starts()
    {
        using var releaseOwner = new ManualResetEventSlim();
        var ownerStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var host = Host(
            writer => new DelegateOwner(writer, (_, _) =>
            {
                ownerStarted.TrySetResult();
                releaseOwner.Wait();
                return Task.CompletedTask;
            }),
            new RecordingCommitter());

        var invocationReturned = new TaskCompletionSource<Task>(TaskCreationOptions.RunContinuationsAsynchronously);
        var caller = new Thread(() => invocationReturned.TrySetResult(
            host.RunAsync((_, _) => Task.CompletedTask, CancellationToken.None)));
        caller.Start();

        var runTask = await invocationReturned.Task.WaitAsync(TimeSpan.FromSeconds(1));
        await ownerStarted.Task.WaitAsync(TimeSpan.FromSeconds(1));
        Assert.False(runTask.IsCompleted);

        releaseOwner.Set();
        await runTask.WaitAsync(TimeSpan.FromSeconds(2));
        caller.Join();
    }

    [Fact]
    public async Task Graceful_shutdown_keeps_close_on_the_owner_path_before_disposal()
    {
        var closeRelease = new ManualResetEventSlim();
        var consumer = ConsumerProxy.Create(closeRelease);
        var settings = ConsumerSettings(
            shutdownDrainTimeout: TimeSpan.FromMilliseconds(75),
            shutdownMode: ConsumerShutdownMode.Graceful);
        var channel = Channel.CreateUnbounded<OwnedRecord<string, string>>();
        var owner = new ConsumerOwner<string, string>(
            settings,
            channel.Writer,
            new NullMetrics(),
            NullLoggerFactory.Instance,
            consumerFactory: _ => consumer.Consumer);
        using var cancellation = new CancellationTokenSource();
        cancellation.Cancel();

        var runTask = Task.Run(() => owner.RunAsync(cancellation.Token));
        Assert.True(consumer.CloseStarted.Wait(TimeSpan.FromSeconds(1)));

        Assert.False(runTask.IsCompleted);
        Assert.Equal(0, consumer.DisposeCount);

        closeRelease.Set();
        await runTask.WaitAsync(TimeSpan.FromSeconds(1));
        await owner.DisposeAsync();
        Assert.Equal(1, consumer.DisposeCount);
    }

    [Fact]
    public async Task Bounded_shutdown_never_starts_uncancellable_close_and_disposes_immediately()
    {
        var closeRelease = new ManualResetEventSlim();
        var consumer = ConsumerProxy.Create(closeRelease);
        var settings = ConsumerSettings(
            shutdownDrainTimeout: TimeSpan.FromMilliseconds(75),
            shutdownMode: ConsumerShutdownMode.Bounded);
        var channel = Channel.CreateUnbounded<OwnedRecord<string, string>>();
        var owner = new ConsumerOwner<string, string>(
            settings,
            channel.Writer,
            new NullMetrics(),
            NullLoggerFactory.Instance,
            consumerFactory: _ => consumer.Consumer);
        using var cancellation = new CancellationTokenSource();
        cancellation.Cancel();

        await owner.RunAsync(cancellation.Token).WaitAsync(TimeSpan.FromSeconds(1));
        await owner.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromMilliseconds(250));

        Assert.False(consumer.CloseStarted.IsSet);
        Assert.Equal(1, consumer.DisposeCount);
        Assert.True(consumer.Disposed.Task.IsCompletedSuccessfully);
    }

    [Fact]
    public async Task Queued_commit_keeps_an_immutable_snapshot_of_batch_offsets()
    {
        using var closeRelease = new ManualResetEventSlim(initialState: true);
        var consumer = ConsumerProxy.Create(closeRelease);
        var channel = Channel.CreateUnbounded<OwnedRecord<string, string>>();
        var owner = new ConsumerOwner<string, string>(
            ConsumerSettings(),
            channel.Writer,
            new NullMetrics(),
            NullLoggerFactory.Instance,
            consumerFactory: _ => consumer.Consumer);
        var committer = new OwnerCommandOffsetCommitter<string, string>(owner);
        var partition = new TopicPartition("release-blocker-test", new Partition(0));
        owner.Dispatch(Message());
        var mutableOffsets = new Dictionary<TopicPartition, LeasedOffset>
        {
            [partition] = new(new Offset(42), new AssignmentLease(1)),
        };

        await committer.CommitLeasedAsync(mutableOffsets, CancellationToken.None);
        mutableOffsets.Clear();
        using var cancellation = new CancellationTokenSource();
        cancellation.Cancel();

        await owner.RunAsync(cancellation.Token);
        await owner.DisposeAsync();

        var committed = Assert.Single(consumer.Committed);
        Assert.Equal(partition, committed.TopicPartition);
        Assert.Equal(42, committed.Offset.Value);
    }

    [Fact]
    public async Task Bounded_host_disposes_consumer_and_metrics_without_starting_close()
    {
        using var closeRelease = new ManualResetEventSlim();
        var consumer = ConsumerProxy.Create(closeRelease);
        var settings = ConsumerSettings(
            shutdownDrainTimeout: TimeSpan.FromMilliseconds(75),
            shutdownMode: ConsumerShutdownMode.Bounded);
        var metrics = new DisposableMetrics();
        await using var host = new KafkaBatchConsumerHost<string, string>(
            settings,
            new SizeOrLingerBatchAccumulator<string, string>(1, TimeSpan.Zero),
            new PassThroughProcessor(),
            metrics,
            NullLoggerFactory.Instance,
            writer => new ConsumerOwner<string, string>(
                settings,
                writer,
                metrics,
                NullLoggerFactory.Instance,
                consumerFactory: _ => consumer.Consumer),
            new RecordingCommitter());
        using var cancellation = new CancellationTokenSource();
        cancellation.Cancel();

        await host.RunAsync((_, _) => Task.CompletedTask, cancellation.Token)
            .WaitAsync(TimeSpan.FromSeconds(1));
        await host.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromMilliseconds(250));

        Assert.False(consumer.CloseStarted.IsSet);
        Assert.Equal(1, consumer.DisposeCount);
        Assert.Equal(1, metrics.DisposeCount);
        Assert.True(metrics.Disposed.Task.IsCompletedSuccessfully);
    }

    [Fact]
    public void Producer_handle_pool_rejects_unsafe_sharding()
    {
        var settings = new KafkaProducerSettings
        {
            ProducerConfig = new ProducerConfig { BootstrapServers = "127.0.0.1:1" },
            EnableSharding = true,
            ShardCount = 3,
        };

        var error = Assert.Throws<InvalidOperationException>(() =>
            new ProducerHandlePool<string, string>(
                settings,
                _ => { },
                NullLoggerFactory.Instance));

        Assert.Contains("cannot preserve Kafka partition ordering", error.Message);
    }

    private static KafkaConsumerSettings ConsumerSettings(
        TimeSpan? shutdownDrainTimeout = null,
        ConsumerShutdownMode shutdownMode = ConsumerShutdownMode.Graceful) => new()
    {
        ConsumerConfig = new ConsumerConfig
        {
            BootstrapServers = "127.0.0.1:1",
            GroupId = "release-blocker-test",
            EnableAutoCommit = false,
        },
        Topics = new[] { "release-blocker-test" },
        ChannelCapacity = 4,
        BatchMaxSize = 1,
        ShutdownDrainTimeout = shutdownDrainTimeout ?? TimeSpan.FromSeconds(1),
        ShutdownMode = shutdownMode,
    };

    private static KafkaBatchConsumerHost<string, string> Host(
        Func<ChannelWriter<OwnedRecord<string, string>>, IConsumerOwner<string, string>> ownerFactory,
        IOffsetCommitter committer,
        KafkaConsumerSettings? settings = null) =>
        new(
            settings ?? ConsumerSettings(),
            new SizeOrLingerBatchAccumulator<string, string>(1, TimeSpan.FromMinutes(1)),
            new PassThroughProcessor(),
            new NullMetrics(),
            NullLoggerFactory.Instance,
            ownerFactory,
            committer);

    private static ConsumeResult<string, string> Message() => new()
    {
        Topic = "release-blocker-test",
        Partition = new Partition(0),
        Offset = new Offset(0),
        Message = new Message<string, string> { Key = "key", Value = "value" },
    };

    private static OwnedRecord<string, string> OwnedMessage() =>
        new(Message(), new AssignmentLease(1));

    private sealed class FaultingOwner : IConsumerOwner<string, string>
    {
        private readonly ChannelWriter<OwnedRecord<string, string>> _writer;
        private readonly Exception _failure;

        public FaultingOwner(
            ChannelWriter<OwnedRecord<string, string>> writer,
            Exception failure)
        {
            _writer = writer;
            _failure = failure;
        }

        public bool StartedOnThreadPool { get; private set; }

        public Task RunAsync(
            CancellationToken cancellationToken,
            Task? processingCompleted = null,
            ShutdownDeadline? shutdownDeadline = null)
        {
            StartedOnThreadPool = Thread.CurrentThread.IsThreadPoolThread;
            Assert.True(_writer.TryWrite(OwnedMessage()));
            return Task.FromException(_failure);
        }

        public void TryAcknowledge(OwnerCommand.Acknowledge command) { }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class DelegateOwner : IConsumerOwner<string, string>
    {
        private readonly Func<DelegateOwner, CancellationToken, Task> _run;

        public DelegateOwner(
            ChannelWriter<OwnedRecord<string, string>> writer,
            Func<DelegateOwner, CancellationToken, Task> run)
        {
            Writer = writer;
            _run = run;
        }

        public ChannelWriter<OwnedRecord<string, string>> Writer { get; }

        public async Task RunAsync(
            CancellationToken cancellationToken,
            Task? processingCompleted = null,
            ShutdownDeadline? shutdownDeadline = null)
        {
            try
            {
                await _run(this, cancellationToken);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
            }
            finally
            {
                Writer.TryComplete();
            }
        }

        public void TryAcknowledge(OwnerCommand.Acknowledge command) { }
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private class ConsumerProxy : DispatchProxy
    {
        private ManualResetEventSlim _closeRelease = null!;
        private int _disposeCount;

        public IConsumer<string, string> Consumer { get; private set; } = null!;
        public ManualResetEventSlim CloseStarted { get; } = new();
        public TaskCompletionSource Disposed { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public int DisposeCount => Volatile.Read(ref _disposeCount);
        public List<TopicPartitionOffset> Committed { get; } = new();

        public ConsumerProxy() { }

        public static ConsumerProxy Create(ManualResetEventSlim closeRelease)
        {
            var consumer = DispatchProxy.Create<IConsumer<string, string>, ConsumerProxy>();
            var proxy = (ConsumerProxy)(object)consumer;
            proxy.Consumer = consumer;
            proxy._closeRelease = closeRelease;
            return proxy;
        }

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
        {
            switch (targetMethod?.Name)
            {
                case nameof(IConsumer<string, string>.Close):
                    CloseStarted.Set();
                    _closeRelease.Wait();
                    return null;
                case nameof(IDisposable.Dispose):
                    Interlocked.Increment(ref _disposeCount);
                    Disposed.TrySetResult();
                    return null;
                case nameof(IConsumer<string, string>.Commit):
                    if (args is [IEnumerable<TopicPartitionOffset> offsets])
                        Committed.AddRange(offsets);
                    return null;
                case "get_Assignment":
                    return Array.Empty<TopicPartition>();
                case "get_Subscription":
                    return Array.Empty<string>();
                case "get_Name":
                case "get_MemberId":
                    return "test-consumer";
                default:
                    return targetMethod?.ReturnType == typeof(void)
                        ? null
                        : targetMethod?.ReturnType.IsValueType == true
                        ? Activator.CreateInstance(targetMethod.ReturnType)
                        : null;
            }
        }
    }

    private sealed class PassThroughProcessor : IBatchProcessor<string, string>
    {
        public async Task ProcessAsync(
            IReadOnlyList<ConsumeResult<string, string>> batch,
            Func<ConsumeResult<string, string>, CancellationToken, Task> handler,
            Action<ConsumeResult<string, string>> onAcknowledged,
            CancellationToken cancellationToken)
        {
            foreach (var message in batch)
            {
                await handler(message, cancellationToken);
                onAcknowledged(message);
            }
        }
    }

    private sealed class RecordingCommitter : IOffsetCommitter
    {
        public int CommitCount { get; private set; }

        public ValueTask CommitAsync(
            IReadOnlyDictionary<TopicPartition, Offset> offsets,
            CancellationToken cancellationToken)
        {
            CommitCount++;
            return ValueTask.CompletedTask;
        }
    }

    private sealed class NullMetrics : IConsumerMetrics
    {
        public void RecordConsumed(int count = 1) { }
        public void RecordProcessed(int count = 1) { }
        public void RecordProcessingFailed(int count = 1) { }
        public void RecordBatchSize(int size) { }
        public void RecordProcessingLatency(TimeSpan elapsed) { }
        public void RecordCommitLatency(TimeSpan elapsed) { }
        public void RecordCommitFailure() { }
        public void RecordLag(string topic, int partition, long lag) { }
        public void RecordPartitionPaused(string topic, int partition) { }
        public void RecordPartitionResumed(string topic, int partition) { }
    }

    private sealed class DisposableMetrics : IConsumerMetrics, IDisposable
    {
        private int _disposeCount;

        public TaskCompletionSource Disposed { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public int DisposeCount => Volatile.Read(ref _disposeCount);

        public void Dispose()
        {
            Interlocked.Increment(ref _disposeCount);
            Disposed.TrySetResult();
        }

        public void RecordConsumed(int count = 1) { }
        public void RecordProcessed(int count = 1) { }
        public void RecordProcessingFailed(int count = 1) { }
        public void RecordBatchSize(int size) { }
        public void RecordProcessingLatency(TimeSpan elapsed) { }
        public void RecordCommitLatency(TimeSpan elapsed) { }
        public void RecordCommitFailure() { }
        public void RecordLag(string topic, int partition, long lag) { }
        public void RecordPartitionPaused(string topic, int partition) { }
        public void RecordPartitionResumed(string topic, int partition) { }
    }
}

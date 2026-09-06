using System.Diagnostics;
using System.Reflection;
using System.Threading.Channels;
using Confluent.Kafka;
using KafkaHighThroughput.Consumer.Abstractions;
using KafkaHighThroughput.Consumer.Configuration;
using KafkaHighThroughput.Consumer.Internal;
using Microsoft.Extensions.Logging.Abstractions;

namespace KafkaHighThroughput.Tests;

public sealed class ConsumerCorrectnessTests
{
    [Fact]
    public async Task Host_and_owner_share_one_shutdown_deadline()
    {
        var handlerStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var handlerCancelled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var settings = Settings(TimeSpan.FromMilliseconds(300));
        var owner = new DeadlineOwner(TimeSpan.FromMilliseconds(220));
        await using var host = Host(settings, owner, new RecordingCommitter());
        using var cancellation = new CancellationTokenSource();

        var runTask = host.RunAsync(async (_, token) =>
        {
            handlerStarted.TrySetResult();
            try
            {
                await Task.Delay(Timeout.InfiniteTimeSpan, token);
            }
            catch (OperationCanceledException) when (token.IsCancellationRequested)
            {
                handlerCancelled.TrySetResult();
                throw;
            }
        }, cancellation.Token);

        await handlerStarted.Task.WaitAsync(TimeSpan.FromSeconds(2));
        var stopwatch = Stopwatch.StartNew();
        cancellation.Cancel();
        await runTask.WaitAsync(TimeSpan.FromSeconds(2));

        await handlerCancelled.Task.WaitAsync(TimeSpan.FromSeconds(1));
        Assert.InRange(stopwatch.Elapsed, TimeSpan.FromMilliseconds(250), TimeSpan.FromMilliseconds(430));
    }

    [Fact]
    public async Task Final_batch_finishing_before_shared_deadline_is_committed()
    {
        var handlerStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var settings = Settings(TimeSpan.FromMilliseconds(400));
        var owner = new DeadlineOwner(TimeSpan.FromMilliseconds(300));
        var committer = new RecordingCommitter();
        await using var host = Host(settings, owner, committer);
        using var cancellation = new CancellationTokenSource();

        var runTask = host.RunAsync(async (_, _) =>
        {
            handlerStarted.TrySetResult();
            await Task.Delay(TimeSpan.FromMilliseconds(220));
        }, cancellation.Token);

        await handlerStarted.Task.WaitAsync(TimeSpan.FromSeconds(2));
        cancellation.Cancel();
        await runTask.WaitAsync(TimeSpan.FromSeconds(2));

        Assert.Equal(1, committer.CommitCount);
    }

    [Fact]
    public async Task Revoked_partitions_commit_only_the_completed_contiguous_prefix()
    {
        var consumer = ConsumerProxy.Create();
        var owner = Owner(consumer);
        var partition = new TopicPartition("orders", new Partition(0));
        owner.Dispatch(Message(partition, 0));
        owner.Dispatch(Message(partition, 1));
        owner.Dispatch(Message(partition, 2));
        owner.TryAcknowledge(Acknowledge(partition, 0));
        owner.TryAcknowledge(Acknowledge(partition, 2));

        owner.HandlePartitionsRevoked(new[] { new TopicPartitionOffset(partition, Offset.Unset) });

        var committed = Assert.Single(consumer.Committed);
        Assert.Equal(partition, committed.TopicPartition);
        Assert.Equal(1, committed.Offset.Value);
        await owner.DisposeAsync();
    }

    [Fact]
    public async Task Lost_partitions_are_never_committed()
    {
        var consumer = ConsumerProxy.Create();
        var owner = Owner(consumer);
        var partition = new TopicPartition("orders", new Partition(0));
        owner.Dispatch(Message(partition, 0));
        owner.TryAcknowledge(Acknowledge(partition, 0));

        owner.HandlePartitionsLost(new[] { new TopicPartitionOffset(partition, Offset.Unset) });

        Assert.Empty(consumer.Committed);
        Assert.Equal(0, consumer.CommitAttempts);
        await owner.DisposeAsync();
    }

    [Fact]
    public async Task Partial_commit_failure_advances_only_successful_partition_progress()
    {
        var first = new TopicPartition("orders", new Partition(0));
        var second = new TopicPartition("orders", new Partition(1));
        var consumer = ConsumerProxy.Create();
        consumer.CommitHandler = offsets => throw new TopicPartitionOffsetException(new List<TopicPartitionOffsetError>
        {
            new(offsets.Single(x => x.TopicPartition == first), new Error(ErrorCode.NoError)),
            new(offsets.Single(x => x.TopicPartition == second), new Error(ErrorCode.Local_State)),
        });
        var owner = Owner(consumer);
        owner.Dispatch(Message(first, 0));
        owner.Dispatch(Message(second, 0));
        await owner.SendCommandAsync(
            new OwnerCommand.Commit
            {
                Offsets = new Dictionary<TopicPartition, Offset>
                {
                    [first] = new Offset(1),
                    [second] = new Offset(1),
                },
            },
            CancellationToken.None);
        using var cancellation = new CancellationTokenSource();
        cancellation.Cancel();

        await owner.RunAsync(cancellation.Token);

        var progress = Progress(owner);
        Assert.Equal(1, progress[first].CommittedExclusiveUpTo.Value);
        Assert.Equal(Offset.Unset, progress[second].CommittedExclusiveUpTo);
        await owner.DisposeAsync();
    }

    [Fact]
    public async Task Failed_commit_does_not_advance_progress()
    {
        var partition = new TopicPartition("orders", new Partition(0));
        var consumer = ConsumerProxy.Create();
        consumer.CommitHandler = _ => throw new KafkaException(new Error(ErrorCode.Local_State));
        var owner = Owner(consumer);
        owner.Dispatch(Message(partition, 0));
        await owner.SendCommandAsync(
            new OwnerCommand.Commit
            {
                Offsets = new Dictionary<TopicPartition, Offset> { [partition] = new Offset(1) },
            },
            CancellationToken.None);
        using var cancellation = new CancellationTokenSource();
        cancellation.Cancel();

        await owner.RunAsync(cancellation.Token);

        Assert.Equal(Offset.Unset, Progress(owner)[partition].CommittedExclusiveUpTo);
        await owner.DisposeAsync();
    }

    private static KafkaBatchConsumerHost<string, string> Host(
        KafkaConsumerSettings settings,
        IConsumerOwner<string, string> owner,
        IOffsetCommitter committer) =>
        new(
            settings,
            new SizeOrLingerBatchAccumulator<string, string>(1, TimeSpan.FromMinutes(1)),
            new PassThroughProcessor(),
            new NullMetrics(),
            NullLoggerFactory.Instance,
            writer =>
            {
                if (owner is DeadlineOwner deadlineOwner)
                    deadlineOwner.SetWriter(writer);
                return owner;
            },
            committer);

    private static ConsumerOwner<string, string> Owner(ConsumerProxy consumer) =>
        new(
            Settings(TimeSpan.FromMilliseconds(100)),
            Channel.CreateUnbounded<ConsumeResult<string, string>>().Writer,
            new NullMetrics(),
            NullLoggerFactory.Instance,
            consumerFactory: _ => consumer.Consumer);

    private static KafkaConsumerSettings Settings(TimeSpan timeout) => new()
    {
        ConsumerConfig = new ConsumerConfig
        {
            BootstrapServers = "127.0.0.1:1",
            GroupId = "consumer-correctness-test",
            EnableAutoCommit = false,
        },
        Topics = new[] { "orders" },
        BatchMaxSize = 1,
        ChannelCapacity = 4,
        ShutdownDrainTimeout = timeout,
        ShutdownMode = ConsumerShutdownMode.Bounded,
    };

    private static ConsumeResult<string, string> Message(TopicPartition partition, long offset) => new()
    {
        TopicPartitionOffset = new TopicPartitionOffset(partition, new Offset(offset)),
        Message = new Message<string, string> { Key = offset.ToString(), Value = "value" },
    };

    private static OwnerCommand.Acknowledge Acknowledge(TopicPartition partition, long offset) => new()
    {
        Partition = partition,
        Offset = new Offset(offset),
    };

    private static Dictionary<TopicPartition, PartitionProgress> Progress(ConsumerOwner<string, string> owner) =>
        (Dictionary<TopicPartition, PartitionProgress>)typeof(ConsumerOwner<string, string>)
            .GetField("_progress", BindingFlags.Instance | BindingFlags.NonPublic)!
            .GetValue(owner)!;

    private sealed class DeadlineOwner : IConsumerOwner<string, string>
    {
        private readonly TimeSpan _ownerShutdownWork;
        private ChannelWriter<ConsumeResult<string, string>>? _writer;

        public DeadlineOwner(TimeSpan ownerShutdownWork) => _ownerShutdownWork = ownerShutdownWork;

        public void SetWriter(ChannelWriter<ConsumeResult<string, string>> writer) => _writer = writer;

        public async Task RunAsync(
            CancellationToken cancellationToken,
            Task? processingCompleted = null,
            ShutdownDeadline? shutdownDeadline = null)
        {
            Assert.NotNull(_writer);
            Assert.True(_writer.TryWrite(Message(new TopicPartition("orders", new Partition(0)), 0)));
            try
            {
                await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
            }

            shutdownDeadline!.Start();
            _writer.TryComplete();
            await Task.Delay(_ownerShutdownWork);
        }

        public void TryAcknowledge(OwnerCommand.Acknowledge command) { }
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class RecordingCommitter : IOffsetCommitter
    {
        private int _commitCount;
        public int CommitCount => Volatile.Read(ref _commitCount);

        public ValueTask CommitAsync(
            IReadOnlyDictionary<TopicPartition, Offset> offsets,
            CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref _commitCount);
            return ValueTask.CompletedTask;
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

    private sealed class NullMetrics : IConsumerMetrics
    {
        public void RecordConsumed(int count = 1) { }
        public void RecordProcessed(int count = 1) { }
        public void RecordProcessingFailed(int count = 1) { }
        public void RecordBatchSize(int size) { }
        public void RecordProcessingLatency(TimeSpan elapsed) { }
        public void RecordCommitLatency(TimeSpan elapsed) { }
        public void RecordCommitFailure() { }
        public void RecordCommitSuccess() { }
        public void RecordRebalance(string kind) { }
        public void RecordPoll() { }
        public void RecordQueueDepth(int depth) { }
        public void RecordLag(string topic, int partition, long lag) { }
        public void RecordPartitionPaused(string topic, int partition) { }
        public void RecordPartitionResumed(string topic, int partition) { }
    }

    private class ConsumerProxy : DispatchProxy
    {
        private int _commitAttempts;

        public ConsumerProxy() { }

        public IConsumer<string, string> Consumer { get; private set; } = null!;
        public Action<IReadOnlyList<TopicPartitionOffset>>? CommitHandler { get; set; }
        public List<TopicPartitionOffset> Committed { get; } = new();
        public int CommitAttempts => Volatile.Read(ref _commitAttempts);

        public static ConsumerProxy Create()
        {
            var consumer = DispatchProxy.Create<IConsumer<string, string>, ConsumerProxy>();
            var proxy = (ConsumerProxy)(object)consumer;
            proxy.Consumer = consumer;
            return proxy;
        }

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
        {
            switch (targetMethod?.Name)
            {
                case nameof(IConsumer<string, string>.Commit) when args is [{ } offsetsArgument]:
                {
                    var offsets = ((IEnumerable<TopicPartitionOffset>)offsetsArgument).ToArray();
                    Interlocked.Increment(ref _commitAttempts);
                    CommitHandler?.Invoke(offsets);
                    Committed.AddRange(offsets);
                    return offsets.ToList();
                }
                case nameof(IConsumer<string, string>.Commit):
                    return new List<TopicPartitionOffset>();
                case nameof(IConsumer<string, string>.Consume):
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
}

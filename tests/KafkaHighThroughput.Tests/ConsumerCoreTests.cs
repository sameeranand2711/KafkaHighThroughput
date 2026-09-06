using Confluent.Kafka;
using KafkaHighThroughput.Consumer.Abstractions;
using KafkaHighThroughput.Consumer.Internal;
using Microsoft.Extensions.Logging.Abstractions;

namespace KafkaHighThroughput.Tests;

public sealed class ConsumerCoreTests
{
    [Fact]
    public void Accumulator_flushes_at_size_and_drain_is_stable()
    {
        var accumulator = new SizeOrLingerBatchAccumulator<string, string>(2, TimeSpan.FromMinutes(1));
        var first = Message(0, 10);
        var second = Message(0, 11);

        accumulator.Add(first);
        Assert.False(accumulator.ShouldFlush());
        accumulator.Add(second);
        Assert.True(accumulator.ShouldFlush());

        var drained = accumulator.Drain();
        accumulator.Add(Message(0, 12));

        Assert.Equal(new[] { first, second }, drained);
        Assert.Single(accumulator.Drain());
    }

    [Fact]
    public void Accumulator_flushes_when_linger_expires()
    {
        var accumulator = new SizeOrLingerBatchAccumulator<string, string>(10, TimeSpan.Zero);
        accumulator.Add(Message(0, 1));

        Assert.True(accumulator.ShouldFlush());
        Assert.Equal(TimeSpan.Zero, accumulator.TimeUntilNextFlushCheck);
    }

    [Fact]
    public void Offset_tracker_keeps_next_offset_for_each_partition_and_resets()
    {
        var tracker = new OffsetTracker();
        tracker.Track(new[] { Message(0, 4), Message(1, 8), Message(0, 2), Message(0, 7) });

        Assert.Equal(8, tracker.CurrentOffsets[new TopicPartition("topic", 0)].Value);
        Assert.Equal(9, tracker.CurrentOffsets[new TopicPartition("topic", 1)].Value);

        tracker.Reset();
        Assert.Empty(tracker.CurrentOffsets);
    }

    [Fact]
    public async Task Retry_policy_retries_then_succeeds()
    {
        var attempts = 0;
        var metrics = new RecordingMetrics();
        var policy = new ExponentialBackoffRetryPolicy<string, string>(
            3, TimeSpan.Zero, NullDeadLetterHandler<string, string>.Instance, metrics,
            NullLogger.Instance);

        await policy.ExecuteAsync(Message(0, 1), (_, _) =>
        {
            attempts++;
            return attempts < 3 ? Task.FromException(new InvalidOperationException("transient")) : Task.CompletedTask;
        }, CancellationToken.None);

        Assert.Equal(3, attempts);
        Assert.Equal(1, metrics.Processed);
        Assert.Equal(0, metrics.Failed);
    }

    [Fact]
    public async Task Retry_policy_stops_consumer_by_default_after_dead_lettering()
    {
        var deadLetter = new RecordingDeadLetterHandler();
        var policy = new ExponentialBackoffRetryPolicy<string, string>(
            1, TimeSpan.Zero, deadLetter, new RecordingMetrics(), NullLogger.Instance);

        var error = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            policy.ExecuteAsync(Message(0, 1), (_, _) => throw new InvalidOperationException("poison"), CancellationToken.None));

        Assert.Equal("poison", error.Message);
        Assert.Equal(1, deadLetter.Count);
    }

    [Fact]
    public async Task Retry_policy_continues_only_when_explicitly_configured()
    {
        var policy = new ExponentialBackoffRetryPolicy<string, string>(
            1, TimeSpan.Zero, NullDeadLetterHandler<string, string>.Instance,
            new RecordingMetrics(), NullLogger.Instance,
            PoisonMessageBehavior.ContinueAfterDeadLetter);

        await policy.ExecuteAsync(
            Message(0, 1), (_, _) => throw new InvalidOperationException("discarded intentionally"), CancellationToken.None);
    }

    [Fact]
    public async Task Retry_policy_propagates_caller_cancellation_without_dead_lettering()
    {
        var deadLetter = new RecordingDeadLetterHandler();
        var policy = new ExponentialBackoffRetryPolicy<string, string>(
            3, TimeSpan.Zero, deadLetter, new RecordingMetrics(), NullLogger.Instance);
        using var cts = new CancellationTokenSource();
        cts.Cancel();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            policy.ExecuteAsync(Message(0, 1), (_, token) => Task.FromCanceled(token), cts.Token));
        Assert.Equal(0, deadLetter.Count);
    }

    private static ConsumeResult<string, string> Message(int partition, long offset) => new()
    {
        Topic = "topic",
        Partition = new Partition(partition),
        Offset = new Offset(offset),
        Message = new Message<string, string> { Key = "key", Value = "value" },
    };

    private sealed class RecordingDeadLetterHandler : IDeadLetterHandler<string, string>
    {
        public int Count { get; private set; }

        public Task HandleAsync(ConsumeResult<string, string> message, Exception exception, CancellationToken cancellationToken)
        {
            Count++;
            return Task.CompletedTask;
        }
    }

    private sealed class RecordingMetrics : IConsumerMetrics
    {
        public int Processed { get; private set; }
        public int Failed { get; private set; }
        public void RecordConsumed(int count = 1) { }
        public void RecordProcessed(int count = 1) => Processed += count;
        public void RecordProcessingFailed(int count = 1) => Failed += count;
        public void RecordBatchSize(int size) { }
        public void RecordProcessingLatency(TimeSpan elapsed) { }
        public void RecordCommitLatency(TimeSpan elapsed) { }
        public void RecordCommitFailure() { }
        public void RecordLag(string topic, int partition, long lag) { }
        public void RecordPartitionPaused(string topic, int partition) { }
        public void RecordPartitionResumed(string topic, int partition) { }
    }
}

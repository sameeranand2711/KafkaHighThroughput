using System.Threading.Channels;
using Confluent.Kafka;
using KafkaHighThroughput.Consumer.Abstractions;
using KafkaHighThroughput.Consumer.Configuration;
using Microsoft.Extensions.Logging;
using KafkaHighThroughput.Diagnostics;
using KafkaHighThroughput.Hosting.Health;
using KafkaHighThroughput.Serialization;
using KafkaHighThroughput.Serialization.Internal;

namespace KafkaHighThroughput.Consumer.Internal;

/// <summary>
/// Exclusively owns one native consumer. Poll, commit, pause/resume, and rebalance
/// callbacks remain on this path; other pipeline components communicate through channels.
/// Downstream handoff never blocks polling: records use a bounded deferred buffer and
/// assignments pause when both buffers are full.
/// </summary>
internal sealed class ConsumerOwner<TKey, TValue> : IConsumerOwner<TKey, TValue>
{
    private readonly IConsumer<TKey, TValue> _consumer;
    private readonly ChannelWriter<OwnedRecord<TKey, TValue>> _dataWriter;
    private readonly Channel<OwnerCommand> _controlChannel;
    private readonly KafkaConsumerSettings _settings;
    private readonly IConsumerMetrics _metrics;
    private readonly ILogger _logger;
    private readonly KafkaConsumerHealthState? _healthState;
    private readonly bool _reportCachedLag;

    // Owner-confined dispatched and acknowledged progress for current assignments.
    private readonly Dictionary<TopicPartition, PartitionProgress> _progress = new();
    private readonly Dictionary<TopicPartition, AssignmentLease> _assignmentLeases = new();
    private long _nextAssignmentLease;

    // Owner-confined assignments paused for downstream backlog.
    private readonly HashSet<TopicPartition> _pausedPartitions = new();

    // Owner-confined records consumed before the data channel had capacity.
    private readonly Queue<OwnedRecord<TKey, TValue>> _deferredBuffer = new();

    public ConsumerOwner(
        KafkaConsumerSettings settings,
        ChannelWriter<OwnedRecord<TKey, TValue>> dataWriter,
        IConsumerMetrics metrics,
        ILoggerFactory loggerFactory,
        KafkaConsumerHealthState? healthState = null,
        IKafkaDeserializer<TKey>? keyDeserializer = null,
        IKafkaDeserializer<TValue>? valueDeserializer = null,
        Func<ConsumerBuilder<TKey, TValue>, IConsumer<TKey, TValue>>? consumerFactory = null,
        bool reportCachedLag = true)
    {
        _settings = settings;
        _dataWriter = dataWriter;
        _metrics = metrics;
        _logger = loggerFactory.CreateLogger("KafkaHighThroughput.Consumer.ConsumerOwner");
        _healthState = healthState;
        _reportCachedLag = reportCachedLag;

        // Sized for batch commit commands plus bursty per-message acknowledgements.
        _controlChannel = Channel.CreateBounded<OwnerCommand>(new BoundedChannelOptions(20_000)
        {
            SingleReader = true,
            SingleWriter = false,
            FullMode = BoundedChannelFullMode.Wait,
        });

        // Manual ownership applies to low-level consumers as well as hosted mappings.
        // Copy so the library never mutates caller-owned native configuration.
        var ownedConfig = new ConsumerConfig(settings.ConsumerConfig.ToDictionary(pair => pair.Key, pair => pair.Value))
        {
            EnableAutoCommit = false,
            EnableAutoOffsetStore = false,
        };
        var builder = new ConsumerBuilder<TKey, TValue>(ownedConfig)
            .SetErrorHandler((_, e) =>
            {
                _logger.LogError("Consumer error: {Reason} (fatal={Fatal})", e.Reason, e.IsFatal);
                if (e.IsFatal)
                    _healthState?.MarkFatal(new KafkaException(e));
            })
            .SetPartitionsAssignedHandler((_, partitions) =>
            {
                foreach (var partition in partitions)
                    _assignmentLeases[partition] = new AssignmentLease(++_nextAssignmentLease);
                _metrics.RecordRebalance("assigned");
                _healthState?.Assign(partitions);
                _logger.LogInformation(KafkaLogEvents.PartitionsAssigned, "Partitions assigned: {Partitions}", string.Join(",", partitions));
                // Progress is initialized lazily on first dispatch.
            })
            .SetPartitionsRevokedHandler((_, partitions) =>
            {
                _metrics.RecordRebalance("revoked");
                _healthState?.Revoke(partitions.Select(static partition => partition.TopicPartition));
                _logger.LogInformation(KafkaLogEvents.PartitionsRevoked, "Partitions revoked: {Partitions}", string.Join(",", partitions));

                HandlePartitionsRevoked(partitions);
            })
            .SetPartitionsLostHandler((_, partitions) =>
            {
                _metrics.RecordRebalance("lost");
                _healthState?.Revoke(partitions.Select(static partition => partition.TopicPartition));
                _logger.LogWarning("Partitions lost without a valid commit opportunity: {Partitions}", string.Join(",", partitions));

                HandlePartitionsLost(partitions);
            });

        if (keyDeserializer is not null)
            builder.SetKeyDeserializer(new KafkaDeserializerAdapter<TKey>(keyDeserializer));
        if (valueDeserializer is not null)
            builder.SetValueDeserializer(new KafkaDeserializerAdapter<TValue>(valueDeserializer));

        _consumer = consumerFactory is null ? builder.Build() : consumerFactory(builder);

        _consumer.Subscribe(settings.Topics);
    }

    /// <summary>
    /// Sends a command to the owner, waiting for control-channel capacity when necessary.
    /// </summary>
    public ValueTask SendCommandAsync(OwnerCommand command, CancellationToken cancellationToken)
        => _controlChannel.Writer.WriteAsync(command, cancellationToken);

    /// <summary>
    /// Attempts a non-blocking per-message acknowledgement. A dropped acknowledgement
    /// may reduce revocation commit precision but cannot advance an unsafe offset.
    /// </summary>
    public void TryAcknowledge(OwnerCommand.Acknowledge command)
        => _controlChannel.Writer.TryWrite(command);

    /// <summary>
    /// Polls until cancellation, then stops intake and drains processing and commands
    /// against one shared deadline. Graceful mode closes on the owner path; bounded mode
    /// skips native close.
    /// </summary>
    public async Task RunAsync(
        CancellationToken cancellationToken,
        Task? processingCompleted = null,
        ShutdownDeadline? shutdownDeadline = null)
    {
        shutdownDeadline ??= new ShutdownDeadline(_settings.ShutdownDrainTimeout);
        _healthState?.MarkStarted();
        try
        {
            while (!cancellationToken.IsCancellationRequested)
            {
                DrainControlChannel();
                ConsumeOnce();
            }
        }
        catch (OperationCanceledException)
        {
            // Normal shutdown path - fall through to the bounded drain below.
        }
        catch (Exception exception)
        {
            _healthState?.MarkFatal(exception);
            throw;
        }
        finally
        {
            shutdownDeadline.Start();
            // Stop intake first so the batch loop can drain to completion, but keep
            // the control channel and consumer open until its final commit arrives.
            _dataWriter.TryComplete();
            if (processingCompleted is not null)
                await DrainUntilProcessingCompletesAsync(processingCompleted, shutdownDeadline);

            Shutdown(shutdownDeadline);
            _healthState?.MarkStopped();
        }
    }

    private async Task DrainUntilProcessingCompletesAsync(
        Task processingCompleted,
        ShutdownDeadline shutdownDeadline)
    {
        while (!processingCompleted.IsCompleted && !shutdownDeadline.IsExpired)
        {
            DrainControlChannel();
            var delay = shutdownDeadline.Remaining;
            if (delay > TimeSpan.FromMilliseconds(10))
                delay = TimeSpan.FromMilliseconds(10);
            await Task.WhenAny(processingCompleted, Task.Delay(delay));
        }

        DrainControlChannel();

        if (!processingCompleted.IsCompleted)
        {
            _logger.LogWarning(
                "Shared shutdown deadline expired while waiting for in-flight consumer processing");
        }
    }

    /// <summary>
    /// Drains commands already available without delaying the next consume call.
    /// </summary>
    private void DrainControlChannel()
    {
        while (_controlChannel.Reader.TryRead(out var command))
        {
            switch (command)
            {
                case OwnerCommand.Commit commit:
                    ExecuteLeasedCommit(commit.Offsets);
                    break;

                case OwnerCommand.Acknowledge ack:
                    if (_assignmentLeases.TryGetValue(ack.Partition, out var lease) &&
                        lease == ack.Lease &&
                        _progress.TryGetValue(ack.Partition, out var progress))
                        progress.MarkAcknowledged(ack.Offset);
                    TryResumeIfDrained(ack.Partition);
                    break;
            }
        }
    }

    /// <summary>
    /// Runs synchronously inside Confluent's revoked callback, immediately before
    /// ownership is relinquished. It drains only commands already available and
    /// never waits for in-flight handler work.
    /// </summary>
    internal void HandlePartitionsRevoked(IReadOnlyList<TopicPartitionOffset> partitions)
    {
        DrainControlChannel();
        var completedOffsets = new Dictionary<TopicPartition, Offset>();
        var tracked = new List<(TopicPartition Partition, PartitionProgress Progress, Offset Completed)>();

        foreach (var partition in partitions)
        {
            var tp = partition.TopicPartition;
            _pausedPartitions.Remove(tp);
            _assignmentLeases.Remove(tp);
            ForgetPartitionObservability(tp);

            if (!_progress.TryGetValue(tp, out var progress))
                continue;

            // Commit only the contiguous acknowledged prefix; gaps replay under the next owner.
            var contiguousCompleted = progress.ComputeContiguousCompletedOffset();
            if (contiguousCompleted != Offset.Unset)
                completedOffsets[tp] = contiguousCompleted;

            tracked.Add((tp, progress, contiguousCompleted));
        }

        var committedPartitions = completedOffsets.Count > 0
            ? ExecuteCommit(completedOffsets)
            : new HashSet<TopicPartition>();

        foreach (var (tp, progress, contiguousCompleted) in tracked)
        {
            _progress.Remove(tp);
            _assignmentLeases.Remove(tp);
            var committed = committedPartitions.Contains(tp)
                ? contiguousCompleted
                : Offset.Unset;
            _logger.LogInformation(
                KafkaLogEvents.RebalanceCompleted,
                "Finished processing revocation for {Partition}; dispatched up to {Dispatched}, committed contiguous prefix up to {Committed}",
                tp, progress.Dispatched, committed);
        }
    }

    /// <summary>
    /// Runs synchronously inside Confluent's lost callback. Ownership may already
    /// have transferred, so no command drain or commit is attempted.
    /// </summary>
    internal void HandlePartitionsLost(IReadOnlyList<TopicPartitionOffset> partitions)
    {
        foreach (var partition in partitions)
        {
            var tp = partition.TopicPartition;
            _pausedPartitions.Remove(tp);
            _progress.Remove(tp);
            _assignmentLeases.Remove(tp);
            ForgetPartitionObservability(tp);
        }
    }

    private void ForgetPartitionObservability(TopicPartition partition)
    {
        _messagesSinceLastLagReport.Remove(partition);
        if (_metrics is DiagnosticsConsumerMetrics diagnosticsMetrics)
            diagnosticsMetrics.ForgetPartition(partition.Topic, partition.Partition.Value);
    }

    private void ConsumeOnce()
    {
        ConsumeResult<TKey, TValue>? result;
        try
        {
            // Confluent.Kafka's Consume() is synchronous and may block for PollTimeout.
            // KafkaBatchConsumerHost runs this entire owner loop on one dedicated
            // long-running task, so polling does not consume a new thread-pool work
            // item on every iteration. Assigned/revoked callbacks run synchronously
            // on that same owner thread and no other code accesses the consumer.
            result = _consumer.Consume(_settings.PollTimeout);
            _metrics.RecordPoll();
            _healthState?.MarkPoll();
        }
        catch (ConsumeException ex)
        {
            if (ex.Error.IsFatal || ex.Error.Code is ErrorCode.Local_KeyDeserialization or ErrorCode.Local_ValueDeserialization)
            {
                // Continuing would let a later record commit past this undecodable event.
                _logger.LogError(ex, "Consumer cannot safely continue after {Code}: {Reason}", ex.Error.Code, ex.Error.Reason);
                throw;
            }
            _logger.LogWarning(ex, "Consume error: {Reason}", ex.Error.Reason);
            return;
        }

        // Always try to drain the deferred buffer first, even on an iteration where
        // Consume() returned nothing - this is what lets a paused partition recover
        // and resume promptly rather than waiting for the next real message.
        DrainDeferredBuffer();

        if (result is null || result.IsPartitionEOF)
            return;

        _metrics.RecordConsumed();
        Dispatch(result);
        if (_reportCachedLag)
            MaybeReportLag(result.TopicPartition);
    }

    // The default lag signal uses librdkafka's local watermark cache. It never contacts
    // the broker or blocks the owner loop. The opt-in background monitor disables this
    // approximation and reports committed consumer-group lag independently.
    private const int LagReportInterval = 500;
    private readonly Dictionary<TopicPartition, int> _messagesSinceLastLagReport = new();

    internal void MaybeReportLag(TopicPartition tp)
    {
        _messagesSinceLastLagReport.TryGetValue(tp, out var count);
        count++;

        if (count < LagReportInterval)
        {
            _messagesSinceLastLagReport[tp] = count;
            return;
        }

        _messagesSinceLastLagReport[tp] = 0;

        try
        {
            var watermarks = _consumer.GetWatermarkOffsets(tp);
            if (watermarks.High == Offset.Unset)
                return;

            if (_progress.TryGetValue(tp, out var progress) && progress.Dispatched != Offset.Unset)
            {
                var lag = watermarks.High.Value - progress.Dispatched.Value - 1;
                if (lag < 0) lag = 0;
                _metrics.RecordLag(tp.Topic, tp.Partition.Value, lag);
                _healthState?.RecordLag(tp, lag);
            }
        }
        catch (KafkaException ex)
        {
            // Cached watermarks are best-effort observability only. Missing local
            // state must not create warning noise or affect consumption.
            _logger.LogDebug(ex, "No cached watermark offsets are available for {Partition}", tp);
        }
    }

    internal void Dispatch(ConsumeResult<TKey, TValue> result)
    {
        var tp = result.TopicPartition;

        if (!_assignmentLeases.TryGetValue(tp, out var lease))
        {
            // Unit-test/manual dispatch can bypass the native assignment callback.
            lease = new AssignmentLease(++_nextAssignmentLease);
            _assignmentLeases[tp] = lease;
        }

        var ownedRecord = new OwnedRecord<TKey, TValue>(result, lease);

        if (!_progress.TryGetValue(tp, out var progress))
        {
            progress = new PartitionProgress();
            _progress[tp] = progress;
        }

        // Never await here - TryWrite only. If the data channel is full, the record
        // goes into the small bounded deferred buffer instead of blocking Consume().
        if (_dataWriter.TryWrite(ownedRecord))
        {
            progress.MarkDispatched(result.Offset);
            return;
        }

        _deferredBuffer.Enqueue(ownedRecord);
        progress.MarkDispatched(result.Offset);

        // The buffer is shared across partitions, so pause every current assignment
        // as soon as it reaches its bound. Pausing only the last contributing
        // partition let the remaining assignments continue growing this queue.
        if (_deferredBuffer.Count >= _settings.DeferredBufferCapacity)
        {
            foreach (var assigned in _consumer.Assignment)
                PausePartitionIfNotAlready(assigned);
        }
    }

    private void DrainDeferredBuffer()
    {
        while (_deferredBuffer.Count > 0 && _dataWriter.TryWrite(_deferredBuffer.Peek()))
        {
            _deferredBuffer.Dequeue();
        }

        // Once the deferred buffer has room again, resume any partitions that were
        // paused purely because of buffer pressure (not ones paused for other
        // reasons, if that ever applies in a future policy extension).
        if (_deferredBuffer.Count < _settings.DeferredBufferCapacity && _pausedPartitions.Count > 0)
        {
            foreach (var tp in _pausedPartitions.ToArray())
                TryResumeIfDrained(tp);
        }
    }

    private void PausePartitionIfNotAlready(TopicPartition tp)
    {
        if (!_pausedPartitions.Add(tp)) return;

        try
        {
            _consumer.Pause(new[] { tp });
            _metrics.RecordPartitionPaused(tp.Topic, tp.Partition.Value);
            _logger.LogInformation("Paused {Partition} - downstream data channel and deferred buffer are both full", tp);
        }
        catch (KafkaException ex)
        {
            // A concurrent revocation can invalidate the pause target.
            _logger.LogWarning(ex, "Failed to pause {Partition}", tp);
            _pausedPartitions.Remove(tp);
        }
    }

    private void TryResumeIfDrained(TopicPartition tp)
    {
        if (!_pausedPartitions.Contains(tp)) return;
        if (_deferredBuffer.Count >= _settings.DeferredBufferCapacity) return;

        _pausedPartitions.Remove(tp);

        try
        {
            _consumer.Resume(new[] { tp });
            _metrics.RecordPartitionResumed(tp.Topic, tp.Partition.Value);
            _logger.LogInformation("Resumed {Partition}", tp);
        }
        catch (KafkaException ex)
        {
            _logger.LogWarning(ex, "Failed to resume {Partition}", tp);
        }
    }

    private HashSet<TopicPartition> ExecuteCommit(IReadOnlyDictionary<TopicPartition, Offset> offsets)
    {
        var committedPartitions = new HashSet<TopicPartition>();
        if (offsets.Count == 0) return committedPartitions;

        var buffer = new List<TopicPartitionOffset>(offsets.Count);
        foreach (var (tp, offset) in offsets)
            buffer.Add(new TopicPartitionOffset(tp, offset));

        var sw = System.Diagnostics.Stopwatch.StartNew();
        try
        {
            _consumer.Commit(buffer);
            _metrics.RecordCommitLatency(sw.Elapsed);
            _metrics.RecordCommitSuccess();
            _logger.LogDebug(KafkaLogEvents.CommitSucceeded, "Committed offsets for {PartitionCount} partitions", buffer.Count);

            foreach (var (tp, offset) in offsets)
            {
                MarkCommitted(tp, offset);
                committedPartitions.Add(tp);
            }
        }
        catch (TopicPartitionOffsetException ex)
        {
            _metrics.RecordCommitFailure();

            // A multi-partition commit can partially succeed. Advance only the
            // partitions whose individual result succeeded; stale ownership on one
            // partition must not hide valid progress on another.
            foreach (var result in ex.Results)
            {
                if (!result.Error.IsError)
                {
                    MarkCommitted(result.TopicPartition, result.Offset);
                    committedPartitions.Add(result.TopicPartition);
                    continue;
                }

                if (result.Error.IsFatal)
                    _healthState?.MarkFatal(new KafkaException(result.Error));

                _logger.LogWarning(
                    KafkaLogEvents.CommitFailed,
                    "Offset commit failed for {Partition}: category={Category}, code={Code}, reason={Reason}",
                    result.TopicPartition,
                    ClassifyCommitError(result.Error),
                    result.Error.Code,
                    result.Error.Reason);
            }
        }
        catch (KafkaException ex)
        {
            _metrics.RecordCommitFailure();
            if (ex.Error.IsFatal)
                _healthState?.MarkFatal(ex);

            _logger.LogWarning(
                KafkaLogEvents.CommitFailed,
                ex,
                "Offset commit failed for {PartitionCount} partitions: category={Category}, code={Code}",
                buffer.Count,
                ClassifyCommitError(ex.Error),
                ex.Error.Code);
        }

        return committedPartitions;
    }

    private HashSet<TopicPartition> ExecuteLeasedCommit(
        IReadOnlyDictionary<TopicPartition, LeasedOffset> offsets)
    {
        var currentOffsets = new Dictionary<TopicPartition, Offset>(offsets.Count);
        foreach (var (partition, leasedOffset) in offsets)
        {
            if (_assignmentLeases.TryGetValue(partition, out var currentLease) &&
                currentLease == leasedOffset.Lease)
            {
                currentOffsets[partition] = leasedOffset.Offset;
            }
            else
            {
                _logger.LogDebug(
                    "Ignored stale offset acknowledgement for {Partition} from assignment lease {Lease}",
                    partition,
                    leasedOffset.Lease.Value);
            }
        }

        return ExecuteCommit(currentOffsets);
    }

    private void MarkCommitted(TopicPartition partition, Offset offset)
    {
        if (!_progress.TryGetValue(partition, out var progress))
            return;

        if (progress.CommittedExclusiveUpTo == Offset.Unset ||
            offset.Value > progress.CommittedExclusiveUpTo.Value)
        {
            progress.CommittedExclusiveUpTo = offset;
        }
    }

    private static string ClassifyCommitError(Error error)
    {
        if (error.IsFatal)
            return "fatal";

        if (error.Code is ErrorCode.Local_State or
            ErrorCode.IllegalGeneration or
            ErrorCode.UnknownMemberId or
            ErrorCode.RebalanceInProgress)
        {
            return "ownership-or-generation";
        }

        return error.Code is ErrorCode.Local_Transport or
            ErrorCode.Local_AllBrokersDown or
            ErrorCode.Local_TimedOut or
            ErrorCode.RequestTimedOut or
            ErrorCode.NetworkException or
            ErrorCode.GroupLoadInProgress or
            ErrorCode.GroupCoordinatorNotAvailable or
            ErrorCode.NotCoordinatorForGroup
            ? "retriable"
            : "non-retriable";
    }

    private void Shutdown(ShutdownDeadline shutdownDeadline)
    {
        // Processing has completed or the one shared deadline has expired. Only now
        // close the writer, then apply every command that already made it across the
        // handoff. Late writers fail without ever touching the native consumer.
        _controlChannel.Writer.TryComplete();
        DrainControlChannel();

        if (_settings.ShutdownMode == ConsumerShutdownMode.Bounded)
        {
            // Confluent.Kafka Close() has no cancellation or timeout overload. Do
            // not start a native operation that cannot be stopped while promising a
            // bounded shutdown. DisposeAsync will release the handle with
            // RD_KAFKA_DESTROY_F_NO_CONSUMER_CLOSE, so the broker detects departure
            // through session expiry rather than a synchronous leave-group request.
            _logger.LogInformation(
                "Skipping Consumer.Close() because bounded shutdown mode is configured; " +
                "the consumer group will detect departure after session timeout");
            _dataWriter.TryComplete();
            return;
        }

        // Close has no cancellation/timeout overload. In graceful mode it remains
        // on this exclusive owner thread and may deliberately exceed the deadline;
        // moving it to a background task would break thread confinement and force
        // disposal to coordinate with an uncancellable native operation.
        if (shutdownDeadline.IsExpired)
        {
            _logger.LogInformation(
                "Shared shutdown deadline expired before Consumer.Close(); graceful mode will still wait for a correct native group leave");
        }

        try
        {
            _consumer.Close();
        }
        catch (KafkaException ex)
        {
            _logger.LogWarning(ex, "Consumer.Close() failed during graceful shutdown");
        }

        _dataWriter.TryComplete();
    }

    /// <summary>
    /// Releases the underlying consumer after RunAsync has stopped all owner-thread
    /// access. Graceful mode completed Close synchronously on the owner thread;
    /// bounded mode never started Close.
    /// </summary>
    public ValueTask DisposeAsync()
    {
        _consumer.Dispose();
        return ValueTask.CompletedTask;
    }

}

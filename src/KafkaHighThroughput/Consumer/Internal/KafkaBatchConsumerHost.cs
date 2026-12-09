using System.Threading.Channels;
using System.Runtime.ExceptionServices;
using Confluent.Kafka;
using KafkaHighThroughput.Consumer.Abstractions;
using KafkaHighThroughput.Consumer.Configuration;
using Microsoft.Extensions.Logging;
using KafkaHighThroughput.Hosting.Health;
using KafkaHighThroughput.Serialization;

namespace KafkaHighThroughput.Consumer.Internal;

/// <summary>
/// Connects the consumer owner, bounded data channel, batch processor, and offset
/// committer. Native consumer operations remain owned by
/// <see cref="ConsumerOwner{TKey,TValue}"/>.
/// </summary>
internal sealed class KafkaBatchConsumerHost<TKey, TValue> : IKafkaBatchConsumer<TKey, TValue>
{
    private readonly IBatchAccumulator<TKey, TValue> _accumulator;
    private readonly IBatchProcessor<TKey, TValue> _processor;
    private readonly IConsumerMetrics _metrics;
    private readonly IOffsetCommitter _offsetCommitter;

    private readonly Channel<OwnedRecord<TKey, TValue>> _dataChannel;
    private readonly IConsumerOwner<TKey, TValue> _owner;
    private readonly OffsetTracker _offsetTracker = new();
    private readonly Dictionary<ConsumeResult<TKey, TValue>, AssignmentLease> _recordLeases =
        new(ReferenceEqualityComparer.Instance);

    private readonly ILogger<KafkaBatchConsumerHost<TKey, TValue>> _logger;
    private readonly KafkaConsumerSettings _settings;
    private readonly IDisposable? _lagMonitorRegistration;
    private Task _processingCompletion = Task.CompletedTask;

    internal Task ProcessingCompletion => Volatile.Read(ref _processingCompletion);
    public KafkaBatchConsumerHost(
        KafkaConsumerSettings settings,
        IBatchAccumulator<TKey, TValue> accumulator,
        IBatchProcessor<TKey, TValue> processor,
        IConsumerMetrics metrics,
        ILoggerFactory loggerFactory,
        Func<ConsumerOwner<TKey, TValue>, IOffsetCommitter>? offsetCommitterFactory = null,
        string consumerName = "default",
        KafkaConsumerHealthState? healthState = null,
        IKafkaDeserializer<TKey>? keyDeserializer = null,
        IKafkaDeserializer<TValue>? valueDeserializer = null,
        IDisposable? lagMonitorRegistration = null,
        bool reportCachedLag = true)
    {
        _settings = settings;
        healthState?.Configure(settings.ConsumerConfig, settings.Topics);
        _accumulator = accumulator;
        _processor = processor;
        _metrics = metrics;

        // Bounded backlog signal; the owner pauses partitions instead of blocking.
        _dataChannel = Channel.CreateBounded<OwnedRecord<TKey, TValue>>(new BoundedChannelOptions(settings.ChannelCapacity)
        {
            SingleReader = true,
            SingleWriter = true,
            FullMode = BoundedChannelFullMode.Wait,
        });

        var owner = new ConsumerOwner<TKey, TValue>(
            settings,
            _dataChannel.Writer,
            metrics,
            loggerFactory,
            healthState,
            keyDeserializer,
            valueDeserializer,
            reportCachedLag: reportCachedLag);
        _owner = owner;
        _lagMonitorRegistration = lagMonitorRegistration;

        _offsetCommitter = offsetCommitterFactory?.Invoke(owner)
            ?? new OwnerCommandOffsetCommitter<TKey, TValue>(owner);

        _logger = loggerFactory.CreateLogger<KafkaBatchConsumerHost<TKey, TValue>>();
    }

    internal KafkaBatchConsumerHost(
        KafkaConsumerSettings settings,
        IBatchAccumulator<TKey, TValue> accumulator,
        IBatchProcessor<TKey, TValue> processor,
        IConsumerMetrics metrics,
        ILoggerFactory loggerFactory,
        Func<ChannelWriter<OwnedRecord<TKey, TValue>>, IConsumerOwner<TKey, TValue>> ownerFactory,
        IOffsetCommitter offsetCommitter)
    {
        _settings = settings;
        _accumulator = accumulator;
        _processor = processor;
        _metrics = metrics;
        _dataChannel = CreateDataChannel(settings.ChannelCapacity);
        _owner = ownerFactory(_dataChannel.Writer);
        _offsetCommitter = offsetCommitter;
        _lagMonitorRegistration = null;
        _logger = loggerFactory.CreateLogger<KafkaBatchConsumerHost<TKey, TValue>>();
    }

    public async Task RunAsync(
        Func<ConsumeResult<TKey, TValue>, CancellationToken, Task> messageHandler,
        CancellationToken cancellationToken)
    {
        await Task.Yield();

        // A slow batch loop produces channel pressure that the owner handles by pausing.
        using var ownerCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var batchCts = new CancellationTokenSource();
        var shutdownDeadline = new ShutdownDeadline(_settings.ShutdownDrainTimeout);

        var batchTask = RunBatchLoopAsync(messageHandler, batchCts.Token);
        Volatile.Write(ref _processingCompletion, batchTask);
        var ownerTask = Task.Factory.StartNew(
                () => _owner.RunAsync(ownerCts.Token, batchTask, shutdownDeadline),
                CancellationToken.None,
                TaskCreationOptions.LongRunning,
                TaskScheduler.Default)
            .Unwrap();

        _logger.LogInformation("KafkaBatchConsumerHost started. Owner and batch loop running concurrently.");

        var firstCompleted = await Task.WhenAny(ownerTask, batchTask);
        if (firstCompleted == batchTask)
        {
            shutdownDeadline.Start();
            ownerCts.Cancel();
            try
            {
                await Task.WhenAll(ownerTask, batchTask);
                return;
            }
            finally
            {
                batchCts.Dispose();
            }
        }

        ExceptionDispatchInfo? ownerFailure = null;
        try
        {
            await ownerTask;
        }
        catch (Exception exception)
        {
            ownerFailure = ExceptionDispatchInfo.Capture(exception);
        }
        finally
        {
            shutdownDeadline.Start();
            // ConsumerOwner normally completes this writer itself. Repeating the
            // operation here is harmless and guarantees that an alternate/internal
            // owner implementation cannot leave the batch reader waiting forever.
            _dataChannel.Writer.TryComplete();
        }

        ExceptionDispatchInfo? batchFailure = null;
        try
        {
            await batchTask.WaitAsync(shutdownDeadline.Remaining);
        }
        catch (TimeoutException)
        {
            batchCts.Cancel();
            _logger.LogWarning(
                "Consumer batch drain reached the shared shutdown deadline; cancelling remaining handler work");
        }
        catch (Exception exception)
        {
            batchFailure = ExceptionDispatchInfo.Capture(exception);
        }

        if (batchTask.IsCompleted)
        {
            batchCts.Dispose();
        }
        else
        {
            _ = batchTask.ContinueWith(
                static (task, state) =>
                {
                    _ = task.Exception;
                    ((CancellationTokenSource)state!).Dispose();
                },
                batchCts,
                CancellationToken.None,
                TaskContinuationOptions.ExecuteSynchronously,
                TaskScheduler.Default);
        }

        ownerFailure?.Throw();
        batchFailure?.Throw();
    }

    private static Channel<OwnedRecord<TKey, TValue>> CreateDataChannel(int capacity) =>
        Channel.CreateBounded<OwnedRecord<TKey, TValue>>(new BoundedChannelOptions(capacity)
        {
            SingleReader = true,
            SingleWriter = true,
            FullMode = BoundedChannelFullMode.Wait,
        });

    private async Task RunBatchLoopAsync(
        Func<ConsumeResult<TKey, TValue>, CancellationToken, Task> messageHandler,
        CancellationToken cancellationToken)
    {
        var reader = _dataChannel.Reader;

        // Preserve one pending read across timer wins to honor SingleReader.
        Task<bool>? waitForDataTask = null;

        try
        {
            while (!cancellationToken.IsCancellationRequested)
            {
                waitForDataTask ??= reader.WaitToReadAsync(cancellationToken).AsTask();

                var timeUntilFlush = _accumulator.TimeUntilNextFlushCheck;

                if (timeUntilFlush == Timeout.InfiniteTimeSpan)
                {
                    // No partial batch needs a linger timer.
                    if (!await waitForDataTask) break; // channel completed
                    waitForDataTask = null; // consumed - a fresh one is needed next time
                }
                else
                {
                    using var timerCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
                    var timeoutTask = Task.Delay(timeUntilFlush, timerCts.Token);

                    var completed = await Task.WhenAny(waitForDataTask, timeoutTask);

                    if (completed == waitForDataTask)
                    {
                        timerCts.Cancel(); // stop the timer, it lost
                        if (!await waitForDataTask) break; // channel completed
                        waitForDataTask = null; // consumed - a fresh one is needed next time
                    }
                    // Timer won; reuse the same pending read on the next iteration.
                }

                while (reader.TryRead(out var ownedRecord))
                {
                    _metrics.RecordQueueDepth(reader.CanCount ? reader.Count : 0);
                    var message = ownedRecord.Message;
                    _recordLeases.Add(message, ownedRecord.Lease);
                    _accumulator.Add(message);

                    if (_accumulator.ShouldFlush())
                        await FlushAndCommitAsync(messageHandler, cancellationToken);
                }

                // Flush an overdue partial batch even when the channel is quiet.
                if (_accumulator.ShouldFlush())
                    await FlushAndCommitAsync(messageHandler, cancellationToken);
            }
        }
        catch (OperationCanceledException)
        {
            // Fall through to final drain below.
        }

        // Complete the selected drain policy even after the run token is cancelled.
        if (_accumulator.Count > 0)
            await FlushAndCommitAsync(messageHandler, CancellationToken.None);
    }

    private async Task FlushAndCommitAsync(
        Func<ConsumeResult<TKey, TValue>, CancellationToken, Task> messageHandler,
        CancellationToken cancellationToken)
    {
        var batch = _accumulator.Drain();
        _metrics.RecordQueueDepth(_dataChannel.Reader.CanCount ? _dataChannel.Reader.Count : 0);
        _metrics.RecordBatchSize(batch.Count);

        var sw = System.Diagnostics.Stopwatch.StartNew();

        // Per-message acknowledgments improve revocation precision without serializing
        // parallel handlers on the control channel.
        void OnAcknowledged(ConsumeResult<TKey, TValue> message)
        {
            var command = new OwnerCommand.Acknowledge
            {
                Partition = message.TopicPartition,
                Offset = message.Offset,
                Lease = _recordLeases[message],
            };

            // The batch commit remains authoritative if this advisory write is full.
            _owner.TryAcknowledge(command);
        }

        try
        {
            await _processor.ProcessAsync(batch, messageHandler, OnAcknowledged, cancellationToken);
            _metrics.RecordProcessingLatency(sw.Elapsed);

            _offsetTracker.Track(batch, _recordLeases);
            if (_offsetCommitter is OwnerCommandOffsetCommitter<TKey, TValue> ownerCommitter)
            {
                await ownerCommitter.CommitLeasedAsync(
                    _offsetTracker.CurrentLeasedOffsets,
                    cancellationToken);
            }
            else
            {
                await _offsetCommitter.CommitAsync(_offsetTracker.CurrentOffsets, cancellationToken);
            }
        }
        finally
        {
            for (var index = 0; index < batch.Count; index++)
                _recordLeases.Remove(batch[index]);
            _offsetTracker.Reset();
        }
    }

    public async ValueTask DisposeAsync()
    {
        // By the time DisposeAsync is called, RunAsync's Task.WhenAll should already
        // have observed both the owner and the batch loop exit (the owner completes
        // the data channel when it stops; the batch loop drains and returns after).
        // Stop callbacks before disposing their metrics target.
        try
        {
            _lagMonitorRegistration?.Dispose();
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Failed to dispose the consumer lag monitor registration");
        }

        await _owner.DisposeAsync();

        if (_metrics is IDisposable disposableMetrics)
        {
            var processing = ProcessingCompletion;
            if (processing.IsCompleted)
            {
                disposableMetrics.Dispose();
            }
            else
            {
                _ = DisposeMetricsAfterProcessingAsync(processing, disposableMetrics);
            }
        }
    }

    private static async Task DisposeMetricsAfterProcessingAsync(
        Task processing,
        IDisposable metrics)
    {
        try
        {
            await processing.ConfigureAwait(false);
        }
        catch
        {
            // RunAsync installs an exception-observing continuation for a batch task
            // that exceeds the bounded shutdown window.
        }
        finally
        {
            metrics.Dispose();
        }
    }
}

using Confluent.Kafka;
using KafkaHighThroughput.Consumer.Abstractions;
using KafkaHighThroughput.Hosting.Abstractions;

namespace KafkaHighThroughput.Hosting.Internal;

internal sealed class TransactionalBatchExecutor<TInputKey, TInputValue, TOutputKey, TOutputValue>
{
    private readonly ITransactionalKafkaSession<TInputKey, TInputValue, TOutputKey, TOutputValue> _session;
    private readonly TimeSpan _transactionTimeout;
    private readonly int _retryMaxAttempts;
    private readonly TimeSpan _retryInitialDelay;
    private readonly PoisonMessageBehavior _poisonBehavior;
    private readonly BatchProcessingMode _processingMode;
    private readonly int _maxDegreeOfParallelism;
    private readonly bool _abortOnCancellation;
    private readonly TimeSpan? _handlerTimeout;

    public TransactionalBatchExecutor(
        ITransactionalKafkaSession<TInputKey, TInputValue, TOutputKey, TOutputValue> session,
        TimeSpan transactionTimeout,
        int retryMaxAttempts,
        TimeSpan retryInitialDelay,
        PoisonMessageBehavior poisonBehavior,
        BatchProcessingMode processingMode,
        int maxDegreeOfParallelism,
        bool abortOnCancellation,
        TimeSpan? handlerTimeout = null)
    {
        if (!Enum.IsDefined(poisonBehavior))
            throw new ArgumentOutOfRangeException(nameof(poisonBehavior), "An explicit supported poison-message behavior is required.");
        _session = session;
        _transactionTimeout = transactionTimeout;
        _retryMaxAttempts = retryMaxAttempts;
        _retryInitialDelay = retryInitialDelay;
        _poisonBehavior = poisonBehavior;
        _processingMode = processingMode;
        _maxDegreeOfParallelism = Math.Max(1, maxDegreeOfParallelism);
        _abortOnCancellation = abortOnCancellation;
        _handlerTimeout = handlerTimeout;
    }

    public async Task ExecuteAsync(
        IReadOnlyList<ConsumeResult<TInputKey, TInputValue>> batch,
        Func<ConsumeResult<TInputKey, TInputValue>, IKafkaTransactionContext<TOutputKey, TOutputValue>, CancellationToken, Task> handler,
        Func<ConsumeResult<TInputKey, TInputValue>, Exception, IKafkaTransactionContext<TOutputKey, TOutputValue>, CancellationToken, Task> deadLetterHandler,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(batch);
        if (batch.Count == 0)
            return;

        BatchFailureException? lastFailure = null;
        for (var attempt = 1; attempt <= _retryMaxAttempts; attempt++)
        {
            try
            {
                await ExecuteAttemptAsync(batch, handler, null, deadLetterHandler, cancellationToken);
                return;
            }
            catch (BatchFailureException failure) when (!cancellationToken.IsCancellationRequested)
            {
                lastFailure = failure;
                if (TransactionErrorClassifier.IsFatal(failure.InnerException!))
                    throw failure.InnerException!;

                if (attempt < _retryMaxAttempts)
                {
                    var delay = TimeSpan.FromMilliseconds(
                        Math.Min(_retryInitialDelay.TotalMilliseconds * Math.Pow(2, attempt - 1), 30_000));
                    if (delay > TimeSpan.Zero)
                        await Task.Delay(delay, cancellationToken);
                }
            }
        }

        if (_poisonBehavior == PoisonMessageBehavior.StopConsumer || lastFailure?.IsHandlerFailure != true)
            throw lastFailure?.InnerException ?? new InvalidOperationException("Transactional batch failed without an exception.");

        var poisonMessages = new Dictionary<int, Exception>
        {
            [lastFailure!.Index] = lastFailure.InnerException!,
        };

        while (true)
        {
            try
            {
                await ExecuteAttemptAsync(batch, handler, poisonMessages, deadLetterHandler, cancellationToken);
                return;
            }
            catch (BatchFailureException failure) when (!cancellationToken.IsCancellationRequested)
            {
                if (TransactionErrorClassifier.IsFatal(failure.InnerException!))
                    throw failure.InnerException!;
                if (!failure.IsHandlerFailure)
                    throw failure.InnerException!;
                if (!poisonMessages.TryAdd(failure.Index, failure.InnerException!))
                    throw failure.InnerException!;
            }
        }
    }

    private async Task ExecuteAttemptAsync(
        IReadOnlyList<ConsumeResult<TInputKey, TInputValue>> batch,
        Func<ConsumeResult<TInputKey, TInputValue>, IKafkaTransactionContext<TOutputKey, TOutputValue>, CancellationToken, Task> handler,
        IReadOnlyDictionary<int, Exception>? poisonMessages,
        Func<ConsumeResult<TInputKey, TInputValue>, Exception, IKafkaTransactionContext<TOutputKey, TOutputValue>, CancellationToken, Task> deadLetterHandler,
        CancellationToken stoppingToken)
    {
        stoppingToken.ThrowIfCancellationRequested();
        _session.BeginTransaction();
        var context = new KafkaTransactionContext<TInputKey, TInputValue, TOutputKey, TOutputValue>(_session);
        var transactionOpen = true;

        using var transactionCts = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);
        transactionCts.CancelAfter(_transactionTimeout - TimeSpan.FromSeconds(1));

        try
        {
            await ProcessBatchAsync(batch, context, poisonMessages, handler, deadLetterHandler, transactionCts.Token);
            context.Complete();

            var offsets = TransactionalOffsetCalculator.Calculate(batch);
            RetryTransactionalOperation(
                () => _session.SendOffsetsToTransaction(offsets, _transactionTimeout),
                transactionCts.Token);
            RetryTransactionalOperation(_session.CommitTransaction, transactionCts.Token);
            transactionOpen = false;
        }
        catch (OperationCanceledException) when (!stoppingToken.IsCancellationRequested)
        {
            context.Complete();
            AbortIfRequired(ref transactionOpen, stoppingToken);
            throw new BatchFailureException(0, new TimeoutException(
                $"Transactional batch exceeded its {_transactionTimeout} transaction budget."), isHandlerFailure: false);
        }
        catch (BatchFailureException)
        {
            context.Complete();
            AbortIfRequired(ref transactionOpen, stoppingToken);
            throw;
        }
        catch (Exception ex) when (!stoppingToken.IsCancellationRequested)
        {
            context.Complete();
            AbortIfRequired(ref transactionOpen, stoppingToken);
            throw new BatchFailureException(0, ex, isHandlerFailure: false);
        }
        catch
        {
            context.Complete();
            AbortIfRequired(ref transactionOpen, stoppingToken);
            throw;
        }
    }

    private async Task ProcessBatchAsync(
        IReadOnlyList<ConsumeResult<TInputKey, TInputValue>> batch,
        KafkaTransactionContext<TInputKey, TInputValue, TOutputKey, TOutputValue> context,
        IReadOnlyDictionary<int, Exception>? poisonMessages,
        Func<ConsumeResult<TInputKey, TInputValue>, IKafkaTransactionContext<TOutputKey, TOutputValue>, CancellationToken, Task> handler,
        Func<ConsumeResult<TInputKey, TInputValue>, Exception, IKafkaTransactionContext<TOutputKey, TOutputValue>, CancellationToken, Task> deadLetterHandler,
        CancellationToken cancellationToken)
    {
        if (_processingMode == BatchProcessingMode.OrderedByPartition)
        {
            var partitions = batch
                .Select((message, index) => (message, index))
                .GroupBy(static item => item.message.TopicPartition)
                .Select(static group => group.ToArray())
                .ToArray();

            await Parallel.ForEachAsync(
                partitions,
                new ParallelOptions { MaxDegreeOfParallelism = _maxDegreeOfParallelism, CancellationToken = cancellationToken },
                async (partition, ct) =>
                {
                    foreach (var (message, index) in partition)
                        await InvokeOneAsync(message, index, context, poisonMessages, handler, deadLetterHandler, ct);
                });
            return;
        }

        await Parallel.ForEachAsync(
            Enumerable.Range(0, batch.Count),
            new ParallelOptions { MaxDegreeOfParallelism = _maxDegreeOfParallelism, CancellationToken = cancellationToken },
            async (index, ct) =>
                await InvokeOneAsync(batch[index], index, context, poisonMessages, handler, deadLetterHandler, ct));
    }

    private async ValueTask InvokeOneAsync(
        ConsumeResult<TInputKey, TInputValue> message,
        int index,
        KafkaTransactionContext<TInputKey, TInputValue, TOutputKey, TOutputValue> context,
        IReadOnlyDictionary<int, Exception>? poisonMessages,
        Func<ConsumeResult<TInputKey, TInputValue>, IKafkaTransactionContext<TOutputKey, TOutputValue>, CancellationToken, Task> handler,
        Func<ConsumeResult<TInputKey, TInputValue>, Exception, IKafkaTransactionContext<TOutputKey, TOutputValue>, CancellationToken, Task> deadLetterHandler,
        CancellationToken cancellationToken)
    {
        Exception? poison = null;
        var isDeadLetter = poisonMessages is not null && poisonMessages.TryGetValue(index, out poison);
        using var handlerCts = _handlerTimeout is null
            ? null
            : CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        if (_handlerTimeout is { } handlerTimeout)
            handlerCts!.CancelAfter(handlerTimeout);
        var handlerToken = handlerCts?.Token ?? cancellationToken;
        var operationContext = context.CreateOperationContext();

        try
        {
            if (isDeadLetter)
            {
                await deadLetterHandler(message, poison!, operationContext, handlerToken);
                if (operationContext.ProducedCount == 0)
                {
                    throw new InvalidOperationException(
                        "Transactional dead-letter continuation must publish at least one record in the transaction.");
                }
            }
            else
            {
                await handler(message, operationContext, handlerToken);
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (OperationCanceledException ex) when (handlerCts?.IsCancellationRequested == true)
        {
            throw new BatchFailureException(
                index,
                new TimeoutException($"Transactional handler exceeded its {_handlerTimeout} timeout.", ex),
                isHandlerFailure: !isDeadLetter);
        }
        catch (TransactionalOperationException ex)
        {
            throw new BatchFailureException(index, ex.InnerException!, isHandlerFailure: false);
        }
        catch (Exception ex) when (ex is not BatchFailureException)
        {
            throw new BatchFailureException(index, ex, isHandlerFailure: !isDeadLetter);
        }
    }

    private void AbortIfRequired(ref bool transactionOpen, CancellationToken stoppingToken)
    {
        if (!transactionOpen)
            return;
        transactionOpen = false;

        if (stoppingToken.IsCancellationRequested && !_abortOnCancellation)
            return;

        _session.AbortTransaction();
    }

    private static void RetryTransactionalOperation(Action operation, CancellationToken cancellationToken)
    {
        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();
            try
            {
                operation();
                return;
            }
            catch (KafkaRetriableException)
            {
                cancellationToken.WaitHandle.WaitOne(TimeSpan.FromMilliseconds(10));
            }
        }
    }
}

internal sealed class KafkaTransactionContext<TInputKey, TInputValue, TOutputKey, TOutputValue> :
    IKafkaTransactionContext<TOutputKey, TOutputValue>
{
    private readonly ITransactionalKafkaSession<TInputKey, TInputValue, TOutputKey, TOutputValue> _session;
    private int _active = 1;
    private int _producedCount;

    public KafkaTransactionContext(
        ITransactionalKafkaSession<TInputKey, TInputValue, TOutputKey, TOutputValue> session) =>
        _session = session;

    public int ProducedCount => Volatile.Read(ref _producedCount);

    public KafkaTransactionOperationContext<TInputKey, TInputValue, TOutputKey, TOutputValue> CreateOperationContext() =>
        new(this);

    public async Task<DeliveryResult<TOutputKey, TOutputValue>> ProduceAsync(
        string topic,
        TOutputKey? key,
        TOutputValue value,
        CancellationToken cancellationToken = default)
    {
        if (Volatile.Read(ref _active) == 0)
            throw new ObjectDisposedException(nameof(IKafkaTransactionContext<TOutputKey, TOutputValue>));
        if (string.IsNullOrWhiteSpace(topic))
            throw new ArgumentException("Kafka topic is required.", nameof(topic));

        while (true)
        {
            try
            {
                var result = await _session.ProduceAsync(
                    topic,
                    new Message<TOutputKey, TOutputValue> { Key = key!, Value = value },
                    cancellationToken);
                Interlocked.Increment(ref _producedCount);
                return result;
            }
            catch (ProduceException<TOutputKey, TOutputValue> ex) when (ex.Error.Code == ErrorCode.Local_QueueFull)
            {
                await Task.Delay(TimeSpan.FromMilliseconds(1), cancellationToken);
            }
            catch (KafkaException ex)
            {
                throw new TransactionalOperationException(ex);
            }
        }
    }

    public void Complete() => Interlocked.Exchange(ref _active, 0);
}

internal sealed class KafkaTransactionOperationContext<TInputKey, TInputValue, TOutputKey, TOutputValue> :
    IKafkaTransactionContext<TOutputKey, TOutputValue>
{
    private readonly KafkaTransactionContext<TInputKey, TInputValue, TOutputKey, TOutputValue> _owner;
    private int _producedCount;

    public KafkaTransactionOperationContext(
        KafkaTransactionContext<TInputKey, TInputValue, TOutputKey, TOutputValue> owner) =>
        _owner = owner;

    public int ProducedCount => Volatile.Read(ref _producedCount);

    public async Task<DeliveryResult<TOutputKey, TOutputValue>> ProduceAsync(
        string topic,
        TOutputKey? key,
        TOutputValue value,
        CancellationToken cancellationToken = default)
    {
        var result = await _owner.ProduceAsync(topic, key, value, cancellationToken);
        Interlocked.Increment(ref _producedCount);
        return result;
    }
}

internal static class TransactionalOffsetCalculator
{
    public static IReadOnlyList<TopicPartitionOffset> Calculate<TKey, TValue>(
        IReadOnlyList<ConsumeResult<TKey, TValue>> batch)
    {
        var offsets = new Dictionary<TopicPartition, Offset>();
        foreach (var message in batch)
        {
            var next = new Offset(message.Offset.Value + 1);
            if (!offsets.TryGetValue(message.TopicPartition, out var current) || next.Value > current.Value)
                offsets[message.TopicPartition] = next;
        }

        return offsets.Select(static pair => new TopicPartitionOffset(pair.Key, pair.Value)).ToArray();
    }
}

internal static class TransactionErrorClassifier
{
    public static bool IsFatal(Exception exception)
    {
        exception = exception is BatchFailureException batchFailure && batchFailure.InnerException is not null
            ? batchFailure.InnerException
            : exception;

        if (exception is KafkaTxnRequiresAbortException)
            return false;
        if (exception is KafkaRetriableException)
            return false;
        // Once librdkafka classifies a transaction error as neither retriable nor
        // abortable, the producer must not be reused even when IsFatal is false.
        if (exception is KafkaException)
            return true;
        return false;
    }
}

internal sealed class BatchFailureException : Exception
{
    public BatchFailureException(int index, Exception innerException, bool isHandlerFailure)
        : base($"Transactional batch failed at record index {index}.", innerException)
    {
        Index = index;
        IsHandlerFailure = isHandlerFailure;
    }

    public int Index { get; }
    public bool IsHandlerFailure { get; }
}

internal sealed class TransactionalOperationException : Exception
{
    public TransactionalOperationException(KafkaException innerException)
        : base("Kafka transactional operation failed.", innerException) { }
}

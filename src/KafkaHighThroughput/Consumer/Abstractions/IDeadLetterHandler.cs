using Confluent.Kafka;

namespace KafkaHighThroughput.Consumer.Abstractions;

/// <summary>
/// Receives records after their configured processing attempts are exhausted.
/// </summary>
public interface IDeadLetterHandler<TKey, TValue>
{
    /// <summary>Handles a message after its configured processing attempts are exhausted.</summary>
    Task HandleAsync(ConsumeResult<TKey, TValue> message, Exception exception, CancellationToken cancellationToken);
}

/// <summary>
/// No-op dead-letter handler. The default poison policy still fails the worker after this handler
/// returns; continuing requires explicit configuration.
/// </summary>
public sealed class NullDeadLetterHandler<TKey, TValue> : IDeadLetterHandler<TKey, TValue>
{
    /// <summary>The shared no-op handler instance.</summary>
    public static readonly NullDeadLetterHandler<TKey, TValue> Instance = new();
    private NullDeadLetterHandler() { }

    /// <inheritdoc />
    public Task HandleAsync(ConsumeResult<TKey, TValue> message, Exception exception, CancellationToken cancellationToken)
        => Task.CompletedTask;
}

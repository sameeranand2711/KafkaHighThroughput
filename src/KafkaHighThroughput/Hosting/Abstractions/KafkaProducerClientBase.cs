using KafkaHighThroughput.Producer.Abstractions;

namespace KafkaHighThroughput.Hosting.Abstractions;

/// <summary>
/// Base class for typed producer clients. It coordinates startup readiness and owns
/// disposal of the initialized producer.
///
/// Use the protected <see cref="GetProducerAsync"/> method from your publish methods:
/// <code>
/// public sealed class OrdersProducerClient : KafkaProducerClientBase&lt;string, string&gt;
/// {
///     public override string ProducerName => "primary-cluster";
///
///     public async Task PublishOrderAsync(Order order, CancellationToken ct)
///     {
///         var producer = await GetProducerAsync(ct);
///         await producer.ProduceAsync("orders", order.Id, JsonSerializer.Serialize(order), ct);
///     }
/// }
/// </code>
/// </summary>
public abstract class KafkaProducerClientBase<TKey, TValue> : IKafkaProducerClient<TKey, TValue>, IAsyncDisposable
{
    // Allows early or concurrent resolutions to await hosted initialization.
    private readonly TaskCompletionSource<IKafkaProducer<TKey, TValue>> _producerReady =
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <inheritdoc />
    public abstract string ProducerName { get; }

    /// <summary>
    /// Returns the producer, waiting for hosted startup initialization when necessary.
    /// </summary>
    protected async Task<IKafkaProducer<TKey, TValue>> GetProducerAsync(CancellationToken cancellationToken = default)
    {
        return await _producerReady.Task.WaitAsync(cancellationToken);
    }

    /// <inheritdoc />
    public void OnInitialized(IKafkaProducer<TKey, TValue> producer) => _producerReady.TrySetResult(producer);

    /// <summary>
    /// Flushes records already submitted to native producer handles. It does not drain
    /// records still waiting in the library channel.
    /// </summary>
    public async Task FlushAsync(TimeSpan timeout, CancellationToken cancellationToken = default)
    {
        var producer = await GetProducerAsync(cancellationToken);
        producer.Flush(timeout);
    }

    /// <summary>
    /// Returns a point-in-time snapshot of the underlying producer counters.
    /// </summary>
    public async Task<ProducerMetricsSnapshot> GetMetricsAsync(CancellationToken cancellationToken = default)
    {
        var producer = await GetProducerAsync(cancellationToken);
        return producer.GetMetrics();
    }

    /// <summary>Drains, flushes, and disposes the initialized producer.</summary>
    public async ValueTask DisposeAsync()
    {
        // An uninitialized client owns no producer resource.
        if (_producerReady.Task.IsCompletedSuccessfully)
            await _producerReady.Task.Result.DisposeAsync();
    }
}

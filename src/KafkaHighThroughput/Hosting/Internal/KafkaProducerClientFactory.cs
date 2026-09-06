using KafkaHighThroughput.Producer.Abstractions;
using KafkaHighThroughput.Producer.Configuration;
using KafkaHighThroughput.Producer.Internal;
using KafkaHighThroughput.Hosting.Health;
using KafkaHighThroughput.Serialization;
using Microsoft.Extensions.Logging;

namespace KafkaHighThroughput.Hosting.Internal;

/// <summary>
/// Builds a complete <see cref="IKafkaProducer{TKey,TValue}"/> (dispatcher + handle
/// pool + metrics - the same pieces <c>ProducerServiceCollectionExtensions.AddKafkaProducer</c>
/// wires up) from settings that are only known at runtime, e.g. after an async
/// database lookup - the producer-side mirror of <c>KafkaConsumerWorkerFactory</c>.
///
/// This exists for the same reason its consumer counterpart does: the standard DI
/// registration path needs <see cref="KafkaProducerSettings"/> at container-build
/// time, but producer clients whose config comes from a database need to resolve
/// settings AFTER the host starts (see <c>KafkaProducerClientInitializer</c>) - so
/// this factory does the equivalent wiring on demand.
/// </summary>
internal sealed class KafkaProducerClientFactory
{
    private readonly ILoggerFactory _loggerFactory;
    private readonly KafkaHealthRegistry _healthRegistry;

    public KafkaProducerClientFactory(ILoggerFactory loggerFactory, KafkaHealthRegistry healthRegistry)
    {
        _loggerFactory = loggerFactory;
        _healthRegistry = healthRegistry;
    }

    public IKafkaProducer<TKey, TValue> Create<TKey, TValue>(
        KafkaProducerSettings settings,
        string producerName,
        IProducerDeliveryFailureSink<TKey, TValue>? deliveryFailureSink = null,
        IKafkaSerializer<TKey>? keySerializer = null,
        IKafkaSerializer<TValue>? valueSerializer = null)
    {
        var metrics = settings.EnableMetrics ? new ProducerMetrics(producerName) : (IProducerMetrics)NullProducerMetrics.Instance;
        return new KafkaProducerDispatcher<TKey, TValue>(
            settings,
            metrics,
            _loggerFactory,
            producerName,
            deliveryFailureSink,
            _healthRegistry.GetProducer(producerName),
            keySerializer,
            valueSerializer);
    }
}

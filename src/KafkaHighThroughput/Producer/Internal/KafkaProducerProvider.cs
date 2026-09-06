using KafkaHighThroughput.Producer.Abstractions;
using Microsoft.Extensions.DependencyInjection;

namespace KafkaHighThroughput.Producer.Internal;

/// <summary>
/// Resolves named producers via .NET 8 keyed DI (<c>GetRequiredKeyedService</c>). Each
/// call to <c>AddKafkaProducer&lt;TKey,TValue&gt;(name, settings)</c> registers an
/// <see cref="IKafkaProducer{TKey,TValue}"/> as a keyed singleton under that name; this
/// class is a thin, typed wrapper so application code doesn't need to touch keyed-DI
/// APIs directly, and gets a clearer exception message when a name is missing.
/// </summary>
internal sealed class KafkaProducerProvider : IKafkaProducerProvider
{
    private readonly IServiceProvider _serviceProvider;

    public KafkaProducerProvider(IServiceProvider serviceProvider)
    {
        _serviceProvider = serviceProvider;
    }

    public IKafkaProducer<TKey, TValue> GetProducer<TKey, TValue>(string name)
    {
        try
        {
            return _serviceProvider.GetRequiredKeyedService<IKafkaProducer<TKey, TValue>>(name);
        }
        catch (InvalidOperationException ex)
        {
            throw new InvalidOperationException(
                $"No producer named '{name}' is registered for message type " +
                $"IKafkaProducer<{typeof(TKey).Name}, {typeof(TValue).Name}>. " +
                $"Did you call services.AddKafkaProducer<{typeof(TKey).Name}, {typeof(TValue).Name}>(\"{name}\", settings)?",
                ex);
        }
    }
}

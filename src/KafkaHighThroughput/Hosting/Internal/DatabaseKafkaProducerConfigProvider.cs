using KafkaHighThroughput.Hosting.Abstractions;
using KafkaHighThroughput.Producer.Configuration;
using Microsoft.Extensions.DependencyInjection;

namespace KafkaHighThroughput.Hosting.Internal;

/// <summary>
/// Loads producer configuration rows from a database via
/// <see cref="IKafkaProducerConfigRepository"/> - the producer-side mirror of
/// <c>DatabaseKafkaConsumerConfigProvider</c>. The repository is the seam you
/// implement against your actual data access layer.
/// </summary>
internal sealed class DatabaseKafkaProducerConfigProvider : IKafkaProducerConfigProvider
{
    private readonly IServiceScopeFactory _scopeFactory;

    public DatabaseKafkaProducerConfigProvider(IServiceScopeFactory scopeFactory)
    {
        _scopeFactory = scopeFactory;
    }

    public async Task<KafkaProducerSettings> GetSettingsAsync(string producerName, CancellationToken cancellationToken)
    {
        await using var scope = _scopeFactory.CreateAsyncScope();
        var repository = scope.ServiceProvider.GetRequiredService<IKafkaProducerConfigRepository>();

        var options = await repository.GetByNameAsync(producerName, cancellationToken)
            ?? throw new KafkaConfigurationNotFoundException($"No database configuration found for producer '{producerName}'.");

        return KafkaProducerOptionsMapper.ToSettings(options);
    }
}

using KafkaHighThroughput.Hosting.Abstractions;
using Microsoft.Extensions.DependencyInjection;

namespace KafkaHighThroughput.Hosting.Internal;

/// <summary>
/// Loads and maps consumer configuration through a scoped
/// <see cref="IKafkaConsumerConfigRepository"/> resolution.
/// </summary>
internal sealed class DatabaseKafkaConsumerConfigProvider : IKafkaConsumerConfigProvider
{
    private readonly IServiceScopeFactory _scopeFactory;

    public DatabaseKafkaConsumerConfigProvider(IServiceScopeFactory scopeFactory)
    {
        _scopeFactory = scopeFactory;
    }

    public async Task<KafkaConsumerWorkerConfiguration> GetSettingsAsync(string consumerName, CancellationToken cancellationToken)
    {
        await using var scope = _scopeFactory.CreateAsyncScope();
        var repository = scope.ServiceProvider.GetRequiredService<IKafkaConsumerConfigRepository>();

        var options = await repository.GetByNameAsync(consumerName, cancellationToken)
            ?? throw new KafkaConfigurationNotFoundException($"No database configuration found for consumer '{consumerName}'.");

        return KafkaConsumerOptionsMapper.ToSettings(options);
    }
}

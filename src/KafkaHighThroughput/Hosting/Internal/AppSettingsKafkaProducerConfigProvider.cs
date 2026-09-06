using KafkaHighThroughput.Hosting.Abstractions;
using KafkaHighThroughput.Hosting.Configuration;
using KafkaHighThroughput.Producer.Configuration;
using Microsoft.Extensions.Options;

namespace KafkaHighThroughput.Hosting.Internal;

/// <summary>
/// Resolves producer settings from the bound <see cref="KafkaProducerClientsOptions"/>
/// section (i.e. appsettings.json, or any other configured <c>IConfiguration</c>
/// source) - the producer-side mirror of <c>AppSettingsKafkaConsumerConfigProvider</c>.
/// </summary>
internal sealed class AppSettingsKafkaProducerConfigProvider : IKafkaProducerConfigProvider
{
    private readonly IOptionsMonitor<KafkaProducerClientsOptions> _options;

    public AppSettingsKafkaProducerConfigProvider(IOptionsMonitor<KafkaProducerClientsOptions> options)
    {
        _options = options;
    }

    public Task<KafkaProducerSettings> GetSettingsAsync(string producerName, CancellationToken cancellationToken)
    {
        var match = _options.CurrentValue.Producers
            .FirstOrDefault(p => string.Equals(p.Name, producerName, StringComparison.OrdinalIgnoreCase));

        if (match is null)
            throw new InvalidOperationException(
                $"No configuration found for producer '{producerName}' under '{KafkaProducerClientsOptions.SectionName}'.");

        return Task.FromResult(KafkaProducerOptionsMapper.ToSettings(match));
    }
}

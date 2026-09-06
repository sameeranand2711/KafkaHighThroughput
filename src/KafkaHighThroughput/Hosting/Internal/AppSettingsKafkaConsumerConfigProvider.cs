using KafkaHighThroughput.Hosting.Abstractions;
using KafkaHighThroughput.Hosting.Configuration;
using Microsoft.Extensions.Options;

namespace KafkaHighThroughput.Hosting.Internal;

/// <summary>
/// Resolves consumer worker configuration from the bound
/// <see cref="KafkaConsumerWorkersOptions"/> section (i.e. appsettings.json, or any
/// other configured <c>IConfiguration</c> source - environment variables, Key Vault,
/// etc. all work here for free via the Options pattern).
/// </summary>
internal sealed class AppSettingsKafkaConsumerConfigProvider : IKafkaConsumerConfigProvider
{
    private readonly IOptionsMonitor<KafkaConsumerWorkersOptions> _options;

    public AppSettingsKafkaConsumerConfigProvider(IOptionsMonitor<KafkaConsumerWorkersOptions> options)
    {
        _options = options;
    }

    public Task<KafkaConsumerWorkerConfiguration> GetSettingsAsync(string consumerName, CancellationToken cancellationToken)
    {
        var match = _options.CurrentValue.Consumers
            .FirstOrDefault(c => string.Equals(c.Name, consumerName, StringComparison.OrdinalIgnoreCase));

        if (match is null)
            throw new KafkaConfigurationNotFoundException(
                $"No configuration found for consumer '{consumerName}' under '{KafkaConsumerWorkersOptions.SectionName}'.");

        return Task.FromResult(KafkaConsumerOptionsMapper.ToSettings(match));
    }
}

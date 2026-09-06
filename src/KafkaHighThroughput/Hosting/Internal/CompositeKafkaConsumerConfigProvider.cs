using KafkaHighThroughput.Hosting.Abstractions;
using Microsoft.Extensions.Logging;

namespace KafkaHighThroughput.Hosting.Internal;

/// <summary>
/// Reads database configuration first and falls back to application settings only
/// when the requested database configuration does not exist. Invalid configuration
/// errors are propagated.
/// </summary>
internal sealed class CompositeKafkaConsumerConfigProvider : IKafkaConsumerConfigProvider
{
    private readonly DatabaseKafkaConsumerConfigProvider _database;
    private readonly AppSettingsKafkaConsumerConfigProvider _appSettings;
    private readonly ILogger<CompositeKafkaConsumerConfigProvider> _logger;

    public CompositeKafkaConsumerConfigProvider(
        DatabaseKafkaConsumerConfigProvider database,
        AppSettingsKafkaConsumerConfigProvider appSettings,
        ILogger<CompositeKafkaConsumerConfigProvider> logger)
    {
        _database = database;
        _appSettings = appSettings;
        _logger = logger;
    }

    public async Task<KafkaConsumerWorkerConfiguration> GetSettingsAsync(string consumerName, CancellationToken cancellationToken)
    {
        try
        {
            return await _database.GetSettingsAsync(consumerName, cancellationToken);
        }
        catch (KafkaConfigurationNotFoundException)
        {
            _logger.LogInformation(
                "No database configuration for consumer '{ConsumerName}', falling back to appsettings.json", consumerName);
            return await _appSettings.GetSettingsAsync(consumerName, cancellationToken);
        }
    }
}

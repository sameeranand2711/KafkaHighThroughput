using KafkaHighThroughput.Hosting.Abstractions;
using KafkaHighThroughput.Producer.Configuration;
using Microsoft.Extensions.Logging;

namespace KafkaHighThroughput.Hosting.Internal;

/// <summary>
/// Tries the database provider first; if no row exists for the given producer name,
/// falls back to appsettings.json - the producer-side mirror of
/// <c>CompositeKafkaConsumerConfigProvider</c>.
/// </summary>
internal sealed class CompositeKafkaProducerConfigProvider : IKafkaProducerConfigProvider
{
    private readonly DatabaseKafkaProducerConfigProvider _database;
    private readonly AppSettingsKafkaProducerConfigProvider _appSettings;
    private readonly ILogger<CompositeKafkaProducerConfigProvider> _logger;

    public CompositeKafkaProducerConfigProvider(
        DatabaseKafkaProducerConfigProvider database,
        AppSettingsKafkaProducerConfigProvider appSettings,
        ILogger<CompositeKafkaProducerConfigProvider> logger)
    {
        _database = database;
        _appSettings = appSettings;
        _logger = logger;
    }

    public async Task<KafkaProducerSettings> GetSettingsAsync(string producerName, CancellationToken cancellationToken)
    {
        try
        {
            return await _database.GetSettingsAsync(producerName, cancellationToken);
        }
        catch (KafkaConfigurationNotFoundException)
        {
            _logger.LogInformation(
                "No database configuration for producer '{ProducerName}', falling back to appsettings.json", producerName);
            return await _appSettings.GetSettingsAsync(producerName, cancellationToken);
        }
    }
}

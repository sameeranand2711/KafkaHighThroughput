using KafkaHighThroughput.Producer.Configuration;

namespace KafkaHighThroughput.Hosting.Abstractions;

/// <summary>
/// Resolves runtime settings for a named producer client during host startup.
/// </summary>
public interface IKafkaProducerConfigProvider
{
    /// <summary>
    /// Resolves settings once for the named client. Implementations may perform
    /// asynchronous I/O.
    /// </summary>
    Task<KafkaProducerSettings> GetSettingsAsync(string producerName, CancellationToken cancellationToken);
}

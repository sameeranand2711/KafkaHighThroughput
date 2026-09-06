using KafkaHighThroughput.Consumer.Configuration;

namespace KafkaHighThroughput.Hosting.Abstractions;

/// <summary>
/// Resolves runtime configuration for a named consumer worker during host startup.
/// </summary>
public interface IKafkaConsumerConfigProvider
{
    /// <summary>
    /// Resolves connection, batching, processing, retry, and shutdown settings. Called
    /// once per worker at startup; implementations may perform asynchronous I/O.
    /// </summary>
    Task<KafkaConsumerWorkerConfiguration> GetSettingsAsync(string consumerName, CancellationToken cancellationToken);
}

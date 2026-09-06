using KafkaHighThroughput.Hosting.Configuration;

namespace KafkaHighThroughput.Hosting.Abstractions;

/// <summary>
/// Loads database-backed consumer options for the built-in database configuration provider.
/// </summary>
public interface IKafkaConsumerConfigRepository
{
    /// <summary>
    /// Returns the named options, or <see langword="null"/> when no record exists.
    /// </summary>
    Task<KafkaConsumerWorkerOptions?> GetByNameAsync(string consumerName, CancellationToken cancellationToken);
}

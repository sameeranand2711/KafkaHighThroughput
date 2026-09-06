using KafkaHighThroughput.Hosting.Configuration;

namespace KafkaHighThroughput.Hosting.Abstractions;

/// <summary>
/// Loads database-backed producer options for the built-in database configuration provider.
/// </summary>
public interface IKafkaProducerConfigRepository
{
    /// <summary>
    /// Returns the named options, or <see langword="null"/> when no record exists.
    /// </summary>
    Task<KafkaProducerClientOptions?> GetByNameAsync(string producerName, CancellationToken cancellationToken);
}

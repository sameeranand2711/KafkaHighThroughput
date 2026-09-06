using Testcontainers.Kafka;

namespace KafkaHighThroughput.IntegrationTests;

[AttributeUsage(AttributeTargets.Method)]
internal sealed class DockerKafkaFactAttribute : FactAttribute
{
    public DockerKafkaFactAttribute()
    {
        if (!string.Equals(
                Environment.GetEnvironmentVariable("KAFKA_INTEGRATION_TESTS"),
                "1",
                StringComparison.Ordinal))
        {
            Skip = "Set KAFKA_INTEGRATION_TESTS=1 on a Docker-enabled host to run real-Kafka tests.";
        }
    }
}

[CollectionDefinition(Name)]
public sealed class KafkaCollection : ICollectionFixture<KafkaFixture>
{
    public const string Name = "Kafka integration";
}

public sealed class KafkaFixture : IAsyncLifetime
{
    private KafkaContainer? _container;

    public string BootstrapServers =>
        _container?.GetBootstrapAddress() ?? throw new InvalidOperationException("Kafka fixture is not running.");

    public async Task InitializeAsync()
    {
        if (!string.Equals(Environment.GetEnvironmentVariable("KAFKA_INTEGRATION_TESTS"), "1", StringComparison.Ordinal))
            return;

        _container = new KafkaBuilder("confluentinc/cp-kafka:7.5.12").Build();
        await _container.StartAsync();
    }

    public async Task DisposeAsync()
    {
        if (_container is not null)
            await _container.DisposeAsync();
    }

    public Task PauseKafkaAsync() =>
        (_container ?? throw new InvalidOperationException("Kafka fixture is not running."))
            .PauseAsync();

    public Task UnpauseKafkaAsync() =>
        (_container ?? throw new InvalidOperationException("Kafka fixture is not running."))
            .UnpauseAsync();
}

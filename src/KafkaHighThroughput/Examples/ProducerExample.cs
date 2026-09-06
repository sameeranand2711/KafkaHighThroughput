using KafkaHighThroughput.Hosting.Abstractions;
using KafkaHighThroughput.Hosting.Extensions;
using KafkaHighThroughput.Producer.Abstractions;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace KafkaHighThroughput.Examples;

/// <summary>
/// Self-contained typed-producer example using in-memory configuration. Applications
/// normally supply their host configuration instead.
/// </summary>
public static class ProducerExample
{
    public static async Task RunAsync(CancellationToken cancellationToken)
    {
        var services = new ServiceCollection();
        services.AddLogging(b => b.AddConsole());

        IConfiguration configuration = new ConfigurationBuilder()
            .AddInMemoryCollection(new Dictionary<string, string?>
            {
                ["KafkaProducerClients:Producers:0:Name"] = "example-cluster",
                ["KafkaProducerClients:Producers:0:BootstrapServers"] = "localhost:9092",
                ["KafkaProducerClients:Producers:0:LingerMs"] = "10",
                ["KafkaProducerClients:Producers:0:CompressionType"] = "Lz4",
                ["KafkaProducerClients:Producers:0:Acks"] = "All",
                ["KafkaProducerClients:Producers:0:EnableIdempotence"] = "true",
            })
            .Build();

        // Register infrastructure, then the typed client singleton.
        services.AddKafkaProducerClients(configuration);
        services.AddKafkaProducerClient<ExampleProducerClient, string, string>();

        await using var provider = services.BuildServiceProvider();

        // This standalone example drives hosted startup manually.
        var hostedServices = provider.GetServices<IHostedService>().ToList();
        foreach (var hostedService in hostedServices)
            await hostedService.StartAsync(cancellationToken);

        var client = provider.GetRequiredService<ExampleProducerClient>();

        for (long i = 0; i < 1_000_000; i++)
        {
            await client.PublishAsync(key: (i % 10_000).ToString(), value: $"{{\"id\":{i}}}", cancellationToken);

            if (i % 100_000 == 0)
            {
                var snap = await client.GetMetricsAsync(cancellationToken);
                Console.WriteLine($"produced={snap.Produced} delivered={snap.Delivered} failed={snap.Failed}");
            }
        }

        // PublishAsync confirms enqueue only; flush before exit to await outstanding
        // delivery reports up to the supplied timeout.
        await client.FlushAsync(TimeSpan.FromSeconds(30), cancellationToken);

        var finalSnapshot = await client.GetMetricsAsync(cancellationToken);
        Console.WriteLine(
            $"Done. produced={finalSnapshot.Produced} delivered={finalSnapshot.Delivered} failed={finalSnapshot.Failed}");
    }
}

/// <summary>
/// Example typed producer client.
/// </summary>
public sealed class ExampleProducerClient : KafkaProducerClientBase<string, string>
{
    public override string ProducerName => "example-cluster";

    public async Task PublishAsync(string key, string value, CancellationToken cancellationToken)
    {
        var producer = await GetProducerAsync(cancellationToken);
        await producer.ProduceAsync("high-volume-topic", key, value, cancellationToken);
    }
}

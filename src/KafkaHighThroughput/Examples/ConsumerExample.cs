using Confluent.Kafka;
using KafkaHighThroughput.Hosting.Abstractions;
using KafkaHighThroughput.Hosting.Extensions;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace KafkaHighThroughput.Examples;

/// <summary>
/// Self-contained hosted-consumer example using in-memory configuration. Applications
/// normally supply their host configuration instead.
/// </summary>
public static class ConsumerExample
{
    public static async Task RunAsync(CancellationToken cancellationToken)
    {
        var services = new ServiceCollection();
        services.AddLogging(b => b.AddConsole());

        IConfiguration configuration = new ConfigurationBuilder()
            .AddInMemoryCollection(new Dictionary<string, string?>
            {
                ["KafkaConsumerWorkers:Consumers:0:Name"] = "example-consumer",
                ["KafkaConsumerWorkers:Consumers:0:BootstrapServers"] = "localhost:9092",
                ["KafkaConsumerWorkers:Consumers:0:GroupId"] = "high-throughput-group",
                ["KafkaConsumerWorkers:Consumers:0:Topics:0"] = "high-volume-topic",
                ["KafkaConsumerWorkers:Consumers:0:AutoOffsetReset"] = "Earliest",
                ["KafkaConsumerWorkers:Consumers:0:BatchMaxSize"] = "5000",
                ["KafkaConsumerWorkers:Consumers:0:BatchMaxLingerMs"] = "200",
                ["KafkaConsumerWorkers:Consumers:0:ProcessingMode"] = "Parallel",
                ["KafkaConsumerWorkers:Consumers:0:RetryMaxAttempts"] = "3",
                ["KafkaConsumerWorkers:Consumers:0:RetryInitialDelayMs"] = "100",
            })
            .Build();

        // Register infrastructure, then the topic worker.
        services.AddKafkaConsumerWorkers(configuration);
        services.AddKafkaTopicConsumer<ExampleTopicConsumer, string, string>();

        await using var provider = services.BuildServiceProvider();

        // This standalone example drives hosted lifetime manually.
        var hostedServices = provider.GetServices<IHostedService>().ToList();

        foreach (var hostedService in hostedServices)
            await hostedService.StartAsync(cancellationToken);

        try
        {
            await Task.Delay(Timeout.Infinite, cancellationToken);
        }
        catch (OperationCanceledException)
        {
            // Expected on shutdown.
        }
        finally
        {
            foreach (var hostedService in hostedServices)
                await hostedService.StopAsync(CancellationToken.None);
        }
    }
}

/// <summary>
/// Example typed topic consumer.
/// </summary>
public sealed class ExampleTopicConsumer : IKafkaTopicConsumer<string, string>
{
    private readonly ILogger<ExampleTopicConsumer> _logger;

    public ExampleTopicConsumer(ILogger<ExampleTopicConsumer> logger)
    {
        _logger = logger;
    }

    public string ConsumerName => "example-consumer";

    public Task HandleAsync(ConsumeResult<string, string> message, CancellationToken cancellationToken)
    {
        // The pipeline owns retries, parallelism, and offset commits.
        _logger.LogInformation("Received {Topic}/{Partition}@{Offset}: {Value}",
            message.Topic, message.Partition.Value, message.Offset.Value, message.Message.Value);
        return Task.CompletedTask;
    }
}

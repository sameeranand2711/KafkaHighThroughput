using Confluent.Kafka;
using KafkaHighThroughput.Hosting.Abstractions;
using Microsoft.Extensions.Logging;

namespace KafkaHighThroughput.ConsumerConsole;

public sealed class ExampleTopicConsumer : IKafkaTopicConsumer<string, string>
{
    private readonly ILogger<ExampleTopicConsumer> _logger;

    public ExampleTopicConsumer(ILogger<ExampleTopicConsumer> logger)
    {
        _logger = logger;
    }

    public string ConsumerName => "example-consumer";

    public Task HandleAsync(
        ConsumeResult<string, string> message,
        CancellationToken cancellationToken)
    {
        _logger.LogInformation(
            "Received {Topic}[{Partition}]@{Offset}: key={Key}, value={Value}",
            message.Topic,
            message.Partition.Value,
            message.Offset.Value,
            message.Message.Key,
            message.Message.Value);

        return Task.CompletedTask;
    }
}

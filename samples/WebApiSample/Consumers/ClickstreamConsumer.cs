using Confluent.Kafka;
using KafkaHighThroughput.Hosting.Abstractions;

namespace WebApiSample.Consumers;

/// <summary>
/// Handles messages from the "clickstream" topic, which lives on a completely
/// different Kafka cluster (see "analytics-kafka.internal" vs "localhost:9092" for
/// <see cref="OrdersConsumer"/>/<see cref="PaymentsConsumer"/> in appsettings.Sample.json).
///
/// No special handling is required on the consumer side for this - each worker
/// resolves its own <c>BootstrapServers</c> from its own config entry
/// (<see cref="ConsumerName"/> -> "clickstream-consumer") and opens its own
/// connection, so different consumers naturally support different clusters without
/// any extra wiring. This is unlike the producer side, where multiple clusters
/// sharing a &lt;TKey,TValue&gt; pair need NAMED registration - see Program.cs and
/// the README's "Multiple Kafka clusters" section for why.
/// </summary>
public sealed class ClickstreamConsumer : IKafkaTopicConsumer<string, string>
{
    private readonly ILogger<ClickstreamConsumer> _logger;

    public ClickstreamConsumer(ILogger<ClickstreamConsumer> logger)
    {
        _logger = logger;
    }

    public string ConsumerName => "clickstream-consumer";

    public Task HandleAsync(ConsumeResult<string, string> message, CancellationToken cancellationToken)
    {
        _logger.LogInformation("Clickstream event on partition {Partition}: {Value}", message.Partition.Value, message.Message.Value);
        return Task.CompletedTask;
    }
}

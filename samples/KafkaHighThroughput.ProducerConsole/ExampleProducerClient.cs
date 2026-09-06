using Confluent.Kafka;
using KafkaHighThroughput.Hosting.Abstractions;

namespace KafkaHighThroughput.ProducerConsole;

public sealed class ExampleProducerClient : KafkaProducerClientBase<string, string>
{
    private const string Topic = "high-volume-topic";

    public override string ProducerName => "example-cluster";

    public async Task PublishAsync(string key, string value, CancellationToken cancellationToken)
    {
        var producer = await GetProducerAsync(cancellationToken);
        await producer.ProduceAsync(Topic, key, value, cancellationToken);
    }

    public async Task<DeliveryResult<string, string>> PublishAndWaitAsync(
        string key,
        string value,
        CancellationToken cancellationToken)
    {
        var producer = await GetProducerAsync(cancellationToken);
        return await producer.ProduceAndWaitForDeliveryAsync(
            Topic,
            key,
            value,
            cancellationToken);
    }
}

using System.Text.Json;
using KafkaHighThroughput.Hosting.Abstractions;

namespace WebApiSample.Producers;

/// <summary>
/// Typed publish API for the analytics cluster - a completely separate Kafka cluster
/// from the one <see cref="OrdersProducerClient"/> talks to (see
/// "analytics-kafka.internal" vs "localhost:9092" in appsettings.Sample.json).
///
/// No special handling is required for this - each producer client resolves its own
/// settings from its own named config entry (<see cref="ProducerName"/> ->
/// "analytics-cluster") and constructs its own independent producer connection. This
/// is exactly the scenario that motivated named producer registration in the first
/// place: this client uses &lt;string,string&gt; while <see cref="OrdersProducerClient"/>
/// uses a typed order value, and each gets its own connection, channel, and metrics
/// because each is registered under a distinct name.
/// </summary>
public sealed class AnalyticsProducerClient : KafkaProducerClientBase<string, string>
{
    public override string ProducerName => "analytics-cluster";

    public async Task PublishClickEventAsync(string sessionId, string eventJson, CancellationToken cancellationToken)
    {
        var producer = await GetProducerAsync(cancellationToken);
        await producer.ProduceAsync("clickstream", sessionId, eventJson, cancellationToken);
    }
}

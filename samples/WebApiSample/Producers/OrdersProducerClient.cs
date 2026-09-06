using KafkaHighThroughput.Hosting.Abstractions;
using WebApiSample.Consumers;

namespace WebApiSample.Producers;

/// <summary>
/// Typed publish API for the primary cluster's "orders" topic (and any other
/// primary-cluster topics this client's owner wants to add methods for). This is the
/// producer-side mirror of <see cref="Consumers.OrdersConsumer"/> - a real class, not
/// a producer resolved by string name at the call site.
///
/// Registered via <c>AddProducerClient&lt;OrdersProducerClient, string, OrderMessage&gt;()</c>
/// in Program.cs, which wires it up as a singleton, initialized during host startup
/// from the "primary-cluster" entry in appsettings.json (see <see cref="ProducerName"/>).
/// </summary>
public sealed class OrdersProducerClient : KafkaProducerClientBase<string, OrderMessage>
{
    public override string ProducerName => "primary-cluster";

    public async Task PublishOrderCreatedAsync(OrderMessage order, CancellationToken cancellationToken)
    {
        var producer = await GetProducerAsync(cancellationToken);
        await producer.ProduceAsync("orders", order.OrderId, order, cancellationToken);
    }

}

using Microsoft.AspNetCore.Mvc;
using WebApiSample.Consumers;
using WebApiSample.Producers;

namespace WebApiSample.Controllers;

/// <summary>
/// Demonstrates the whole point of the injected-producer-client pattern: both
/// producer clients are constructor-injected like any other singleton service - no
/// string-keyed lookup, no <c>IKafkaProducerProvider.GetProducer&lt;TKey,TValue&gt;("name")</c>
/// scattered through the codebase. Each client's underlying producer initializes
/// during host startup, but publish calls (like the ones below) transparently await
/// that initialization if it hasn't finished yet - see
/// <c>KafkaProducerClientBase.GetProducerAsync</c> - so this controller works
/// correctly regardless of exactly when producer startup completes relative to the
/// first request.
/// </summary>
[ApiController]
[Route("api/[controller]")]
public sealed class OrdersController : ControllerBase
{
    private readonly OrdersProducerClient _ordersProducer;
    private readonly AnalyticsProducerClient _analyticsProducer;

    public OrdersController(OrdersProducerClient ordersProducer, AnalyticsProducerClient analyticsProducer)
    {
        _ordersProducer = ordersProducer;
        _analyticsProducer = analyticsProducer;
    }

    [HttpPost]
    public async Task<IActionResult> Post([FromBody] OrderMessage order, CancellationToken cancellationToken)
    {
        await _ordersProducer.PublishOrderCreatedAsync(order, cancellationToken);

        //// Fire-and-track an analytics event on the completely separate analytics
        //// cluster - same request, two different Kafka clusters, two independent
        //// producer clients, no coordination required between them.
        //await _analyticsProducer.PublishClickEventAsync(
        //    sessionId: order.CustomerId,
        //    eventJson: $"{{\"event\":\"order_created\",\"orderId\":\"{order.OrderId}\"}}",
        //    cancellationToken);

        return Accepted();
    }
}

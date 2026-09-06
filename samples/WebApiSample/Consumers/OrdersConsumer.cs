using Confluent.Kafka;
using KafkaHighThroughput.Hosting.Abstractions;

namespace WebApiSample.Consumers;

/// <summary>
/// Handles messages from the "orders" topic (primary cluster). This is where
/// order-specific deserialization, validation, and business logic lives - not in
/// Program.cs.
///
/// Registered via <c>AddTopicConsumer&lt;OrdersConsumer, string, OrderMessage&gt;()</c>
/// in Program.cs, which wires it up as its own background worker, configured by the
/// "orders-consumer" entry in appsettings.json (see <see cref="ConsumerName"/>).
///
/// Constructor-injected dependencies here follow normal scoped DI lifetime rules.
/// The default consumer scope creates a fresh consumer and dependency scope for
/// each message.
/// </summary>
public sealed class OrdersConsumer : IKafkaTopicConsumer<string, OrderMessage>
{
    private readonly IOrderRepository _orderRepository;
    private readonly ILogger<OrdersConsumer> _logger;

    public OrdersConsumer(IOrderRepository orderRepository, ILogger<OrdersConsumer> logger)
    {
        _orderRepository = orderRepository;
        _logger = logger;
    }

    /// <summary>Must match the "Name" field of this consumer's entry under "KafkaConsumerWorkers" in appsettings.json.</summary>
    public string ConsumerName => "orders-consumer";

    public async Task HandleAsync(ConsumeResult<string, OrderMessage> message, CancellationToken cancellationToken)
    {
        var order = message.Message.Value;

        _logger.LogInformation("Processing order {OrderId} for customer {CustomerId}", order.OrderId, order.CustomerId);

        await _orderRepository.SaveAsync(order, cancellationToken);
    }
}

/// <summary>Illustrative message contract - replace with your real order event shape.</summary>
public sealed record OrderMessage(string OrderId, string CustomerId, decimal Amount);

public interface IOrderRepository
{
    Task SaveAsync(OrderMessage order, CancellationToken cancellationToken);
}

public sealed class OrderRepository : IOrderRepository
{
    // Inject your DbContextFactory / connection / whatever your real persistence is.
    public Task SaveAsync(OrderMessage order, CancellationToken cancellationToken) => Task.CompletedTask;
}

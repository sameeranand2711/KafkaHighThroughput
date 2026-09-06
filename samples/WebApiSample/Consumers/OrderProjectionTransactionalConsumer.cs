using Confluent.Kafka;
using KafkaHighThroughput.Hosting.Abstractions;

namespace WebApiSample.Consumers;

/// <summary>
/// Optional same-cluster consume-transform-produce example. Register this worker instead
/// of <see cref="OrdersConsumer"/> when the output record and input offset must commit
/// atomically. The handler can be invoked again after an aborted transaction, so it must
/// not perform database, HTTP, payment, or other non-Kafka side effects.
/// </summary>
public sealed class OrderProjectionTransactionalConsumer :
    IKafkaTransactionalTopicConsumer<string, OrderMessage, string, OrderProjection>
{
    public string ConsumerName => "orders-projection-transactional";

    public async Task HandleAsync(
        ConsumeResult<string, OrderMessage> message,
        IKafkaTransactionContext<string, OrderProjection> transaction,
        CancellationToken cancellationToken)
    {
        var order = message.Message.Value;
        var projection = new OrderProjection(order.OrderId, order.CustomerId, order.Amount, "Accepted");

        await transaction.ProduceAsync(
            "order-projections",
            order.OrderId,
            projection,
            cancellationToken);
    }
}

public sealed record OrderProjection(
    string OrderId,
    string CustomerId,
    decimal Amount,
    string Status);

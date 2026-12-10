# Same-cluster transactional processing

Use transactional workers when consumed Kafka offsets and produced Kafka records must commit
atomically on the same cluster. This is an explicit alternative to `IKafkaTopicConsumer`, not a
setting on the default worker.

## Guarantee boundary

The worker guarantees atomic committed Kafka output plus consumed offsets. It does not guarantee a
single handler invocation and cannot include:

- databases or caches
- HTTP calls
- files, email, or payments
- another Kafka cluster
- independently injected producer clients

Use idempotency or an inbox/outbox for external effects. Downstream consumers must set
`IsolationLevel.ReadCommitted` to hide aborted output.

## Handler

```csharp
public sealed class OrderProjectionConsumer :
    IKafkaTransactionalTopicConsumer<string, OrderMessage, string, OrderProjection>
{
    public string ConsumerName => "orders-projection-transactional";

    public Task HandleAsync(
        ConsumeResult<string, OrderMessage> input,
        IKafkaTransactionContext<string, OrderProjection> transaction,
        CancellationToken cancellationToken)
    {
        var order = input.Message.Value;
        var projection = new OrderProjection(
            order.OrderId, order.CustomerId, order.Amount, "Accepted");

        return transaction.ProduceAsync(
            "order-projections",
            input.Message.Key,
            projection,
            cancellationToken);
    }
}
```

Do not retain the transaction context after the handler returns. The engine owns transaction
control and offset commits.

## Registration and identity

```csharp
var replicaOrdinal = builder.Configuration["INSTANCE_ORDINAL"]
    ?? throw new InvalidOperationException("A stable replica ordinal is required.");

builder.Services
    .AddKafkaHighThroughput(builder.Configuration)
    .AddConsumerWorkers()
    .AddTransactionalTopicConsumer<
        OrderProjectionConsumer,
        string, OrderMessage,
        string, OrderProjection>($"orders-projection-{replicaOrdinal}")
    .AddJsonSerialization<OrderMessage>()
    .AddJsonSerialization<OrderProjection>();
```

The transactional ID is required, stable across restarts, and unique among concurrently running
worker instances. It lets a replacement fence a stale producer and resolve its open transaction.

- StatefulSet: derive the ID from workload name plus stable ordinal.
- Deployment: inject a persistent replica identity managed by the deployment platform.
- Do not generate a GUID at process startup.

`transactionTimeout` is optional and defaults to 60 seconds. Startup validation requires the batch,
handler, retry, and commit budget to fit below `MaxPollIntervalMs`.

## Transaction sequence

The worker owns one producer and initializes transactions once. For each batch it:

1. begins a transaction;
2. invokes handlers and waits for output delivery reports;
3. sends the next input offset for every completed partition;
4. commits the transaction.

An abortable failure aborts before the captured batch is retried. Fatal or fenced producer errors
stop that worker; the producer is never reused. After restart, uncommitted input replays and aborted
output remains invisible to `read_committed` consumers.

## Transactional dead-letter handling

`ContinueAfterDeadLetter` is accepted only when the handler overrides `HandleDeadLetterAsync` and
publishes at least one record through the supplied transaction context:

```csharp
public Task HandleDeadLetterAsync(
    ConsumeResult<string, OrderMessage> input,
    Exception exception,
    IKafkaTransactionContext<string, OrderProjection> transaction,
    CancellationToken cancellationToken)
{
    var order = input.Message.Value;
    var failed = new OrderProjection(
        order.OrderId, order.CustomerId, order.Amount, $"Failed: {exception.Message}");

    return transaction.ProduceAsync(
        "orders-dead-letter",
        input.Message.Key,
        failed,
        cancellationToken);
}
```

The dead-letter output and input offset then commit together. A failed record may abort and replay
the entire batch, so measure poison frequency and batch size together.

## Shutdown

Graceful shutdown aborts an open transaction before closing. Bounded shutdown may leave the open
transaction for Kafka to expire; uncommitted output remains hidden and input may replay.

See the compiled
[`OrderProjectionTransactionalConsumer`](../../samples/WebApiSample/Consumers/OrderProjectionTransactionalConsumer.cs)
and the [transaction benchmark](../../benchmarks/README.md#transactional-batch-benchmark).

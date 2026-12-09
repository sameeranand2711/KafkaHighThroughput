# KafkaHighThroughput

A .NET 8 library for high-throughput Kafka producers and consumers built on
[Confluent.Kafka](https://github.com/confluentinc/confluent-kafka-dotnet).

The default path provides bounded backpressure, batching, typed hosted workers, retries,
dead-letter handling, health checks, and ownership-safe shutdown. Optional same-cluster Kafka
transactions use a separate engine, so ordinary producers and consumers pay no transaction cost.

> Package status: preview. Validate throughput, broker compatibility, authentication, and failure
> behavior against your production environment before rollout.

## Install

The package is not published yet. Reference the project from your application:

```xml
<ProjectReference Include="..\KafkaHighThroughput\KafkaHighThroughput.csproj" />
```

The runtime package targets .NET 8 and uses Confluent.Kafka 2.15.0.
The `net8.0` target remains compatible with .NET 10 hosts. For production, deploy on a supported,
patched runtime; the retained target framework does not extend .NET 8 runtime support.

## Five-minute setup

### 1. Register typed clients and workers

```csharp
using KafkaHighThroughput.Hosting;

builder.Services
    .AddKafkaHighThroughput(builder.Configuration)
    .AddProducerClients()
    .AddProducerClient<OrdersProducerClient, string, OrderMessage>()
    .AddConsumerWorkers()
    .AddTopicConsumer<OrdersConsumer, string, OrderMessage>()
    .AddJsonSerialization<OrderMessage>()
    .AddHealthChecks();
```

Infrastructure registration comes before the corresponding typed registrations. Each producer
client and consumer class identifies its configuration by logical name.

### 2. Add a producer client

```csharp
using KafkaHighThroughput.Hosting.Abstractions;

public sealed class OrdersProducerClient : KafkaProducerClientBase<string, OrderMessage>
{
    public override string ProducerName => "primary-cluster";

    public async Task PublishAsync(OrderMessage order, CancellationToken cancellationToken)
    {
        var producer = await GetProducerAsync(cancellationToken);
        await producer.ProduceAsync("orders", order.OrderId, order, cancellationToken);
    }
}
```

`ProduceAsync` completes when the bounded library queue accepts the record. Use
`ProduceAndWaitForDeliveryAsync` when the caller must observe Kafka delivery success or failure.

### 3. Add a consumer

```csharp
using Confluent.Kafka;
using KafkaHighThroughput.Hosting.Abstractions;

public sealed class OrdersConsumer : IKafkaTopicConsumer<string, OrderMessage>
{
    private readonly IOrderRepository _orders;

    public OrdersConsumer(IOrderRepository orders) => _orders = orders;

    public string ConsumerName => "orders-consumer";

    public Task HandleAsync(
        ConsumeResult<string, OrderMessage> message,
        CancellationToken cancellationToken) =>
        _orders.SaveAsync(message.Message.Value, cancellationToken);
}
```

The default `PerMessage` scope gives every concurrent handler invocation fresh scoped dependencies.
Use `PerWorker` only when the consumer and all dependencies are safe for concurrent reuse.

### 4. Configure both names

```json
{
  "KafkaProducerClients": {
    "Producers": [
      {
        "Name": "primary-cluster",
        "BootstrapServers": "localhost:9092",
        "Acks": "All",
        "EnableIdempotence": true,
        "CompressionType": "Lz4"
      }
    ]
  },
  "KafkaConsumerWorkers": {
    "Consumers": [
      {
        "Name": "orders-consumer",
        "BootstrapServers": "localhost:9092",
        "GroupId": "orders-service",
        "Topics": [ "orders" ],
        "ProcessingMode": "OrderedByPartition"
      }
    ]
  }
}
```

See [configuration](../docs/v1/configuration.md) for defaults and tuning guidance.

## Choose the required completion contract

| Requirement | API |
| --- | --- |
| Maximum producer throughput; asynchronous failures go to the configured failure sink | `ProduceAsync` |
| Caller must observe Kafka delivery | `ProduceAndWaitForDeliveryAsync` |
| Consumer side effect may replay and is idempotent | `IKafkaTopicConsumer` |
| Kafka input offset and same-cluster Kafka output must commit atomically | `IKafkaTransactionalTopicConsumer` |

Ordinary consumers provide at-least-once processing. Database, HTTP, payment, email, file, and
other external effects must be idempotent or use an inbox/outbox pattern.
Await the durable commit of consumer effects before returning from the handler. Outbox publishers
must await `ProduceAndWaitForDeliveryAsync`; `ProduceAsync` acknowledges only volatile enqueue.

## Optional transactional processing

Transactional processing is selected explicitly and does not alter the normal worker:

```csharp
builder.Services
    .AddKafkaHighThroughput(builder.Configuration)
    .AddConsumerWorkers()
    .AddTransactionalTopicConsumer<
        OrderProjectionConsumer,
        string, OrderMessage,
        string, OrderProjection>(transactionalId: $"orders-projection-{replicaOrdinal}")
    .AddJsonSerialization<OrderMessage>()
    .AddJsonSerialization<OrderProjection>();
```

The identity must be stable across restarts and unique among concurrently running replicas. The
guarantee covers committed Kafka output plus consumed offsets on the same cluster—not handler
invocation or external effects. Downstream consumers must use `read_committed`.

Read [transactional processing](../docs/v1/transactional-processing.md) before enabling this path.

## Documentation

- [Documentation index](../docs/v1/index.md)
- [Configuration and serialization](../docs/v1/configuration.md)
- [Delivery, retries, and shutdown](../docs/v1/delivery-semantics.md)
- [Transactional processing](../docs/v1/transactional-processing.md)
- [Hosting, lifetimes, and extensibility](../docs/v1/extensibility.md)
- [Metrics and health checks](../docs/v1/observability.md)
- [Kubernetes deployment](deploy/kubernetes/README.md)
- [Benchmarks](benchmarks/README.md)
- [Release checklist](../docs/release-checklist.md)

## Samples

- [`KafkaHighThroughput.ProducerConsole`](samples/KafkaHighThroughput.ProducerConsole) publishes to
  `high-volume-topic` using broker-confirmed or enqueue-only delivery.
- [`KafkaHighThroughput.ConsumerConsole`](samples/KafkaHighThroughput.ConsumerConsole) consumes and
  logs records from `high-volume-topic`.
- [`WebApiSample`](samples/WebApiSample) demonstrates ASP.NET Core integration, typed clients, and an
  optional transactional projection handler.

See the [console sample instructions](samples/README.md) to run the producer and consumer together.

## Build and verify

```powershell
dotnet restore KafkaHighThroughput.sln
dotnet build KafkaHighThroughput.sln --configuration Release --no-restore
dotnet test tests\KafkaHighThroughput.Tests\KafkaHighThroughput.Tests.csproj --configuration Release --no-build --no-restore
```

Docker-backed tests are opt-in:

```powershell
$env:KAFKA_INTEGRATION_TESTS='1'
dotnet test tests\KafkaHighThroughput.IntegrationTests\KafkaHighThroughput.IntegrationTests.csproj --configuration Release --no-build --no-restore
```

Actual throughput depends on payload size, partition count, acknowledgements, compression, broker
capacity, network conditions, and handler cost. Benchmark representative workloads rather than
treating a message-rate figure as a package guarantee.

## Roadmap

KafkaHighThroughput is currently distributed as a preview so applications can exercise it under
representative workloads and provide feedback before the public API and operational guidance are
finalized for a stable release.

### Before stable 1.0

- Validate the GitHub Actions workflow from a clean repository checkout, including the required
  Docker-backed Kafka integration job and generated package artifacts.
- Validate the generated NuGet package from an independent application that uses no project
  references or library internals.
- Run sustained, production-representative throughput and failure-recovery tests against a real
  Kafka environment.
- Validate the Kubernetes deployment template when a suitable cluster is available.
- Incorporate preview-user feedback, then finalize the documented behavior and public API baseline.

### After 1.0 — under consideration

- Publish repeatable performance baselines for representative producer, consumer, and
  transactional workloads.
- Expand deployment, observability, and transactional-processing examples.
- Evaluate optional Schema Registry integration without adding dependencies or complexity to the
  core package.
- Evaluate additional supported .NET target frameworks based on user demand.

This roadmap communicates direction rather than guaranteed features or delivery dates. Priorities
may change based on preview feedback and production experience.

# Hosting, lifetimes, and extensibility

## Recommended hosted model

Use one typed producer client per cluster or logical publishing purpose and one typed consumer class
per logical worker. The host starts and stops the underlying Kafka resources.

- Producer clients are singletons. Their serializers and asynchronous delivery-failure sinks must
  be safe for concurrent use.
- Consumer implementations are registered as scoped. `PerMessage` creates a scope for each handler
  invocation; `PerWorker` retains one scope and requires thread-safe dependencies.
- Transactional handlers receive a fresh scope per message. The worker owns one native consumer and
  one transactional producer for its lifetime.

`KafkaProducerClientBase<TKey,TValue>` is the recommended producer base. `GetProducerAsync` waits
for startup initialization and is safe even when hosted services start concurrently.

## Multiple topics and clusters

One producer can publish to multiple topics on its configured cluster. Create another producer
client only for a different cluster, independent tuning/lifetime, or a narrower application API.

For runtime name-based selection, use the lower-level `IKafkaProducerProvider`. Prefer typed clients
when the producer purpose is known at compile time.

## Lower-level registrations

Applications that already hold settings can construct app-managed pipelines directly:

```csharp
services.AddKafkaProducer<string, OrderMessage>("orders", producerSettings);
services.AddKafkaBatchConsumer<string, OrderMessage>(consumerSettings);
```

The batch consumer exposes replaceable `IBatchAccumulator`, `IBatchProcessor`, `IRetryPolicy`,
`IDeadLetterHandler`, and `IConsumerMetrics` services. Offset commits must still route through the
single consumer-owner path; custom code must not call a shared native consumer concurrently.

## Configuration providers

Replace `IKafkaProducerConfigProvider` or `IKafkaConsumerConfigProvider` to load settings from a
database, configuration service, secrets system, or another source. Providers run once per named
client/worker at startup and may perform asynchronous I/O.

Use `KafkaConfigurationNotFoundException` only when an entry is absent. Invalid configuration
should surface as its validation exception so composite providers do not hide it through fallback.

## Startup and failure behavior

Producer client initialization starts during host startup. A client may be resolved before its
initializer runs, so direct `IKafkaProducerClient` implementations must provide readiness behavior;
the supplied base class already does this.

Consumer worker failures default to `KafkaWorkerExceptionBehavior.LogOnly`, which stops only the
failed worker. Select `StopHost` explicitly when any Kafka worker failure should terminate the host.
That option changes the host-wide `BackgroundServiceExceptionBehavior`.

## Topic binding

`producer.ForTopic("orders")` creates a lightweight helper that removes the repeated topic argument
while preserving the distinction between enqueue and delivery acknowledgement.

## Related guides

- [Configuration and serialization](configuration.md)
- [Delivery, retries, and shutdown](delivery-semantics.md)
- [Metrics and health](observability.md)

# KafkaHighThroughput documentation

Start with the root [README](../../README.md). It contains the shortest supported producer and
consumer setup plus the decision point for transactional processing.

## Use the library

- [Configuration and serialization](configuration.md): hosted option defaults, advanced native
  configuration, custom providers, and codecs.
- [Delivery, retries, and shutdown](delivery-semantics.md): enqueue versus delivery acknowledgement,
  consumer commits, poison messages, rebalances, and shutdown modes.
- [Transactional processing](transactional-processing.md): guarantee boundary, stable identity,
  fencing, retries, dead-lettering, and deployment guidance.
- [Hosting, lifetimes, and extensibility](extensibility.md): DI lifetimes, lower-level APIs, multiple
  clusters, startup ordering, and custom providers.
- [Metrics and health checks](observability.md): meter names, readiness checks, and cardinality.
- [Kubernetes deployment](../../deploy/kubernetes/README.md): probes, resources, and termination.
- [Benchmarks](../../benchmarks/README.md): benchmark scope and commands.

## Maintain and release

- [Strong naming and signing policy](strong-naming.md)
- [Release checklist](../release-checklist.md)

## Recommended registration

```csharp
services
    .AddKafkaHighThroughput(configuration)
    .AddProducerClients()
    .AddProducerClient<OrdersProducerClient, string, OrderMessage>()
    .AddConsumerWorkers()
    .AddTopicConsumer<OrdersConsumer, string, OrderMessage>()
    .AddJsonSerialization<OrderMessage>()
    .AddHealthChecks();
```

The original service-collection extensions remain supported. New hosted applications should prefer
the fluent builder so the registration order is visible in one chain.

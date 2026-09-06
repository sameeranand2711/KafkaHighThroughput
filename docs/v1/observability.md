# Observability

## Health checks

Call `services.AddKafkaHighThroughputHealthChecks()` or `.AddHealthChecks()` on the fluent builder.
The standard .NET health service receives two checks:

- `kafka_producers`: unhealthy when any registered producer reports a fatal librdkafka fault.
- `kafka_consumers`: evaluates fatal state, last successful poll age, assignment count, and sampled
  lag. Assignment and lag threshold breaches are degraded; fatal or stale-poll states are unhealthy.

Both registrations have the `kafka` and `ready` tags. The Kubernetes sample maps readiness to the
Kafka checks and keeps liveness focused on process health.

For independently alertable components, call `AddKafkaProducerHealthCheck("name")` or
`AddKafkaConsumerHealthCheck("name")`. These retain the aggregates and add checks named
`kafka_producer_{name}` and `kafka_consumer_{name}`, tagged with `producer` or `consumer` as well as
`kafka` and `ready`. A configured named component that has not registered or initialized is
unhealthy. Use named checks for paging/ownership and aggregates for a simple application readiness
endpoint.

Generated names preserve ASCII letters, digits, `-`, `_`, and `.`, and encode any other UTF-16
character as `~XXXX`; `/` is therefore `~002F`, and a literal `~` is encoded too. This reversible
scheme keeps arbitrary producer/consumer names safe without collapsing distinct names. The optional
explicit health-check name is used verbatim.

## Metrics

Listen to `KafkaHighThroughput.Producer` and `KafkaHighThroughput.Consumer`. Producer counters cover
enqueued, delivered, and failed messages. Consumer instruments cover consumed/processed/failed
messages, batch size, latency, lag, queue depth, retries, dead letters, rebalances, commit outcomes,
partition pauses/resumes, and last-poll age.

Metric tags are bounded to producer name, topic, partition, or event kind. Raw message keys and
values are never recorded.

By default, consumer lag uses librdkafka's non-blocking cached high watermark and is therefore an
approximate, zero-network signal. Enable independently sampled committed consumer-group lag when
readiness or alerting needs a broker-backed measurement:

```csharp
builder.Services
    .AddKafkaHighThroughput(builder.Configuration)
    .AddConsumerWorkers()
    .AddConsumerLagMonitoring()
    .AddTopicConsumer<OrdersConsumer, string, OrderMessage>();
```

The monitor uses a separate admin client and samples every 10 seconds with a 3-second request
timeout. Neither a slow request nor a monitoring failure delays consumption. Override those two
defaults only when necessary:

```csharp
.AddConsumerLagMonitoring(
    interval: TimeSpan.FromSeconds(15),
    requestTimeout: TimeSpan.FromSeconds(5))
```

Broker-backed lag is `latest offset - committed group offset`. It intentionally skips partitions
that do not yet have a committed offset. Because the two values are separate Kafka observations,
the result is a recent operational sample rather than an atomic snapshot.

## Tracing and logs

Listen to the `KafkaHighThroughput` activity source for enqueue, delivery-aware produce, and consume
handler activities. Activities carry messaging metadata but never payload or key contents.

Major lifecycle, delivery, retry, dead-letter, rebalance, and commit logs use stable event IDs in
the producer 1000 range and consumer 2000 range.

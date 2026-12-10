# Configuration and serialization

The hosted path binds two named lists:

- `KafkaProducerClients:Producers`
- `KafkaConsumerWorkers:Consumers`

`ProducerName` and `ConsumerName` select entries case-insensitively. Configuration is resolved once
per client or worker during startup, not per record.

## Producer client options

| Property | Default | Purpose |
| --- | ---: | --- |
| `Name` | required | Logical name used by `IKafkaProducerClient` |
| `BootstrapServers` | required | Kafka bootstrap addresses |
| `LingerMs` | `10` | Time available for native batching |
| `BatchSize` | `1,000,000` | Native batch byte limit |
| `CompressionType` | `Lz4` | `None`, `Gzip`, `Snappy`, `Lz4`, or `Zstd` |
| `Acks` | `All` | `None`, `Leader`, or `All` |
| `EnableIdempotence` | `true` | Enables idempotent producer behavior |
| `QueueBufferingMaxMessages` | `100,000` | Native message queue limit |
| `QueueBufferingMaxKbytes` | `262,144` | Native queue byte limit in KiB |
| `ChannelCapacity` | `256` | Library bounded-channel capacity |
| `EnableSharding` | `false` | Enabling sharding is rejected to preserve partition order |
| `ShardCount` | `2` | Reserved for source compatibility; sharding is unsupported |
| `EnableMetrics` | `true` | Enables producer counters |

Delivery-aware in-flight retention is also bounded by `ChannelCapacity`. Size count limits against
maximum payload size as well as the native queue byte limit. A 500 KB payload and 256 retained records
already require roughly 128 MB per buffer before overhead; queued and in-flight buffers are separate.

## Consumer worker options

| Property | Default | Purpose |
| --- | ---: | --- |
| `Name` | required | Logical name used by `IKafkaTopicConsumer` |
| `BootstrapServers` | required | Kafka bootstrap addresses |
| `GroupId` | required | Consumer group |
| `Topics` | required | Subscribed topics |
| `AutoOffsetReset` | `Earliest` | Initial position without a committed offset |
| `PartitionAssignmentStrategy` | `CooperativeSticky` | Group assignment strategy |
| `FetchMinBytes` | `1,048,576` | Minimum broker fetch response size |
| `FetchWaitMaxMs` | `100` | Maximum fetch wait |
| `SessionTimeoutMs` | `30,000` | Group session timeout |
| `MaxPollIntervalMs` | `300,000` | Maximum supported processing gap |
| `ChannelCapacity` | `512` | Bounded processing queue capacity |
| `BatchMaxSize` | `100` | Maximum records per batch |
| `BatchMaxLingerMs` | `200` | Maximum wait for a partial batch |
| `PollTimeoutMs` | `100` | Timeout for one consume call |
| `MaxDegreeOfParallelism` | `0` | `0` selects `ProcessorCount * 2` |
| `ProcessingMode` | `Parallel` | `Parallel` or `OrderedByPartition` |
| `RetryMaxAttempts` | `3` | Total handler attempts |
| `RetryInitialDelayMs` | `100` | Initial exponential retry delay |
| `HandlerTimeoutMs` | `0` | Per-attempt timeout; `0` disables it |
| `PoisonMessageBehavior` | `StopConsumer` | Stop or continue after dead-letter handling |
| `ShutdownDrainTimeoutSeconds` | `30` | Shared processing/command drain budget |
| `ShutdownMode` | `Graceful` | `Graceful` or `Bounded` |

`OrderedByPartition` preserves order within a partition while allowing different partitions to run
concurrently. `Parallel` makes no ordering guarantee.

## Advanced Kafka configuration

Both hosted option types expose `ClientProperties`, a case-insensitive string dictionary for
TLS, SASL and other native settings. Reserved library-owned settings are rejected; consumer
auto-commit/auto-store remain disabled. The mapper copies dictionaries without modifying them.
Load credentials through a secret provider rather than source-controlled sample settings.
Custom configuration providers may also return Confluent `ProducerConfig` or `ConsumerConfig`.

The lower-level registrations accept those settings directly:

```csharp
services.AddKafkaProducer<string, OrderMessage>(producerSettings);
services.AddKafkaBatchConsumer<string, OrderMessage>(consumerSettings);
```

## Configuration sources

Appsettings is the default. Database-backed configuration requires an application implementation
of `IKafkaProducerConfigRepository` or `IKafkaConsumerConfigRepository`.

```csharp
services.AddScoped<IKafkaConsumerConfigRepository, ConsumerConfigRepository>();
services.UseDatabaseConfigProvider();
```

Composite providers query the database first and fall back to appsettings only when the named row
is absent:

```csharp
services.UseCompositeConfigProvider();
services.UseCompositeProducerConfigProvider();
```

Malformed database configuration does not trigger fallback; validation errors remain visible.

## Serialization

Built-in Confluent codecs cover `string`, `byte[]`, numeric primitives, `Null`, and `Ignore` where
appropriate. Register JSON for application contracts:

```csharp
builder.Services
    .AddKafkaHighThroughput(builder.Configuration)
    .AddJsonSerialization<OrderMessage>();
```

For another wire format, register thread-safe `IKafkaSerializer<T>` and
`IKafkaDeserializer<T>` implementations. Producers may call serializers concurrently.

Use `IKafkaNullableSerializer<T>` to emit compacted-topic tombstones and
`IKafkaNullableDeserializer<T>` when null and zero-length payloads must remain distinguishable.

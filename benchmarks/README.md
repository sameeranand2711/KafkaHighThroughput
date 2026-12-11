# KafkaHighThroughput benchmarks

The benchmark project deliberately separates two kinds of measurement.

After building the solution, verify benchmark discovery directly from the built DLL
without a restore or network access:

```powershell
dotnet benchmarks\KafkaHighThroughput.Benchmarks\bin\Debug\net10.0\KafkaHighThroughput.Benchmarks.dll --list flat
```

For a short execution smoke test (not a performance result), run one in-memory target
with BenchmarkDotNet's `Dry` job:

```powershell
dotnet benchmarks\KafkaHighThroughput.Benchmarks\bin\Debug\net10.0\KafkaHighThroughput.Benchmarks.dll --job Dry --filter "*ProducerApiOverheadBenchmarks*"
```

## API-overhead benchmarks

`ProducerApiOverheadBenchmarks` uses an already-completed implementation of
`IKafkaProducer<TKey,TValue>`. It measures only call-shape overhead (`ValueTask`
enqueue acknowledgement versus `Task` delivery acknowledgement). It does not execute
the dispatcher, librdkafka, serialization, networking, broker acknowledgement, or
delivery callbacks and must not be used for throughput claims.

`ConsumerPathBenchmarks` measures the built-in batch processor algorithms, the
size-or-linger accumulator's ownership-safe batch drain, and DI scope creation with
in-memory messages. It does not poll Kafka or commit offsets.

Run only these controlled local benchmarks with:

```powershell
dotnet run -c Release --project benchmarks\KafkaHighThroughput.Benchmarks -- --filter "*ProducerApiOverheadBenchmarks*" "*ConsumerPathBenchmarks*"
```

## Real dispatcher benchmarks

`KafkaProducerDispatcherBenchmarks` runs the actual bounded channel, dispatcher pump,
Confluent producer, and Kafka broker path. Its enqueue benchmark ends when the library
channel accepts the record; its delivery benchmark ends only after the broker confirms
persistence. It creates a unique eight-partition topic for each run and measures 128-byte
and 1,024-byte values with `Acks.All`, idempotence, LZ4 compression, and one caller.

For a repeatable local smoke run against the pinned Kafka test container:

```powershell
$env:KAFKA_BENCHMARK_USE_TESTCONTAINER='1'
dotnet benchmarks\KafkaHighThroughput.Benchmarks\bin\Release\net10.0\KafkaHighThroughput.Benchmarks.dll --job short --filter "*KafkaProducerDispatcherBenchmarks*"
```

Alternatively, supply a dedicated external broker:

```powershell
$env:KAFKA_BENCHMARK_BOOTSTRAP_SERVERS='localhost:9092'
dotnet benchmarks\KafkaHighThroughput.Benchmarks\bin\Release\net10.0\KafkaHighThroughput.Benchmarks.dll --job short --filter "*KafkaProducerDispatcherBenchmarks*"
```

Do not run real-broker benchmarks in normal CI. Use a dedicated broker, record broker
and client configuration with results, warm the broker first, and benchmark realistic
message sizes and concurrency before making tuning decisions.

## Transactional batch benchmark

`KafkaTransactionalBatchBenchmarks` measures the separate exactly-once engine. Each operation
begins one transaction, delivery-confirms 100 outputs, sends the corresponding input offsets, and
commits. It reports 128-byte and 1,024-byte outputs. Polling and application handler cost are
excluded, so report this as transactional batch commit latency and throughput—not as a comparison
with the weaker enqueue-only acknowledgement.

```powershell
$env:KAFKA_BENCHMARK_USE_TESTCONTAINER='1'
dotnet benchmarks\KafkaHighThroughput.Benchmarks\bin\Release\net10.0\KafkaHighThroughput.Benchmarks.dll --job short --filter "*KafkaTransactionalBatchBenchmarks*"
```

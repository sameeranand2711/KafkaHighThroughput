# Console samples

The producer and consumer console applications are independent executable examples built on the
library's typed hosted-client APIs. They communicate through `high-volume-topic` on
`localhost:9092` by default.

## Prerequisites

- .NET 10 SDK
- A reachable Kafka broker
- A topic named `high-volume-topic`

Create the topic with your Kafka administration tooling. For example, from a Kafka installation:

```bash
kafka-topics --bootstrap-server localhost:9092 \
  --create --if-not-exists \
  --topic high-volume-topic \
  --partitions 3 \
  --replication-factor 1
```

To use another broker, edit each application's `appsettings.json` or set the corresponding .NET
configuration environment variable.

PowerShell:

```powershell
$env:KafkaProducerClients__Producers__0__BootstrapServers = "kafka-host:9092"
$env:KafkaConsumerWorkers__Consumers__0__BootstrapServers = "kafka-host:9092"
```

## Run the consumer

Start this first and leave it running:

```powershell
dotnet run --project samples\KafkaHighThroughput.ConsumerConsole
```

The process logs every consumed key, value, partition, and offset. Its optional committed-lag
monitor uses a separate Kafka admin client, so lag requests never delay consumer polling. Press
Ctrl+C to stop it after the producer finishes; stop the consumer before stopping Kafka so graceful
shutdown can complete.

## Run the producer

In another terminal, publish ten records and wait for Kafka to confirm each delivery:

```powershell
dotnet run --project samples\KafkaHighThroughput.ProducerConsole -- 10
```

The application prints the topic, partition, and offset returned by Kafka and exits with a nonzero
code if any delivery fails.

To exercise the library's higher-throughput enqueue path, add `--enqueue`:

```powershell
dotnet run --project samples\KafkaHighThroughput.ProducerConsole -- 10000 --enqueue
```

In enqueue mode, each publish call completes when the bounded library channel accepts the record.
Before exiting, the sample waits up to 30 seconds for the producer metrics to account for every
delivery or failure.

Expected result:

- Producer: `failed=0` and `delivered` equals the requested count.
- Consumer: one log entry for each produced record.
- Reusing the same consumer group resumes from its committed offsets. Change `GroupId` when you
  want to replay the topic from the beginning.

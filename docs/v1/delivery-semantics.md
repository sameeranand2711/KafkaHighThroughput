# Delivery, retries, and shutdown

## Producer completion

`ProduceAsync` is enqueue-aware. It completes after the bounded library channel accepts the record,
not after Kafka acknowledges it. Native delivery failures are recorded and sent to the optional
`IProducerDeliveryFailureSink<TKey,TValue>`.

`ProduceAndWaitForDeliveryAsync` uses the same ordered channel and native handle, and completes
only with persisted Kafka delivery or a failure. Use it for durable outbox publication. Enqueue
acceptance and the optional, bounded failure-sink queue are not durable storage.

Cancellation applies while waiting for channel acceptance. After acceptance, delivery-aware calls
await the delivery result; cancelling a caller cannot retract an accepted record. Unknown outcomes
must be retried with the same business event ID and deduplicated by the consumer. Once disposal
begins, new operations are rejected; disposal drains and flushes or explicitly fails accepted work.
`Flush` alone does not drain the managed channel. Keep idempotence enabled and `Acks.All` for durable
events, with appropriate broker replication and minimum in-sync replicas.

## Consumer processing

Ordinary consumers are at-least-once:

1. Polling feeds a bounded processing pipeline.
2. A batch processor invokes the handler in parallel or ordered by partition.
3. Each message is acknowledged only after its retry policy completes normally.
4. The owner commits only completed batch offsets or an acknowledged prefix during revocation.

A crash, rebalance, bounded shutdown, or commit failure can replay a handler. Make external effects
idempotent. A successful handler return authorizes acknowledgement: await the durable database
transaction commit, including inbox/business/outbox changes, before returning. Propagate commit
failures. Kafka transactions cannot enlist an external database. Native auto-commit and automatic
offset storage are disabled on a copied configuration for hosted and lower-level consumers.

## Retries and poison messages

`RetryMaxAttempts` includes the first attempt. Delays use exponential backoff from
`RetryInitialDelayMs`. `HandlerTimeoutMs` is cooperative: it cancels the handler token but cannot
forcibly stop code that ignores cancellation.
The previous invocation is always awaited before another attempt starts or its scope is disposed.
Key/value deserialization failures stop consumption; they cannot be skipped and committed past.
Repair or durably quarantine the offending raw event before restarting.

`StopConsumer`, the default, invokes the dead-letter handler after retries and then faults the
worker. The input offset is not advanced.

`ContinueAfterDeadLetter` invokes the dead-letter handler and treats successful dead-lettering as
handled, allowing the offset to advance. If the dead-letter destination is not atomic with the
offset commit, it must tolerate replay. Transactional workers impose a stricter same-transaction
dead-letter contract; see [transactional processing](transactional-processing.md).
Continuation requires an explicitly registered handler that awaits durable storage or broker
delivery. A dead-letter failure leaves the source offset uncommitted.

## Rebalances

The native consumer is owned by one internal task. Polling, commits, pause/resume, and rebalance
callbacks remain on that owner path.

- Revoked partitions commit only their already-acknowledged contiguous prefix.
- Lost partitions are removed without committing because ownership may already have transferred.
- Work that finishes after ownership is relinquished may replay.
- Assignment leases reject late acknowledgements and commit commands from revoked generations.
  Offset gaps from compaction or aborted transactions are permitted, but unfinished delivered
  records block the revocation prefix. External effects still require idempotency or fencing.

## Shutdown

`ShutdownDrainTimeout` is one monotonic budget shared by in-flight processing and pending owner
commands. It is not restarted at each layer.

| Mode | Behavior | Tradeoff |
| --- | --- | --- |
| `Graceful` | Drains, commits, calls native `Close()`, then disposes | Best group-leave behavior; native close can exceed the drain budget |
| `Bounded` | Drains to the deadline, skips native `Close()`, and disposes | Avoids starting an uninterruptible close; uncommitted input may replay after session expiry |

Confluent's synchronous commit and close operations do not expose cancellation tokens. The library
does not dispose a native handle while another operation may still be using it.

For Kubernetes, leave margin between the library drain timeout and the pod termination grace period.
See the [deployment sample](../../deploy/kubernetes/README.md).

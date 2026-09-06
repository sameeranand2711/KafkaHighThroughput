# Delivery, retries, and shutdown

## Producer completion

`ProduceAsync` is enqueue-aware. It completes after the bounded library channel accepts the record,
not after Kafka acknowledges it. Native delivery failures are recorded and sent to the optional
`IProducerDeliveryFailureSink<TKey,TValue>`.

`ProduceAndWaitForDeliveryAsync` bypasses the library channel and completes with Kafka's delivery
result. Use it when a request cannot report success until Kafka confirms delivery. It has higher
per-call overhead and should not replace enqueue acknowledgement on every high-volume path.

Both methods apply caller cancellation. Once disposal begins, new operations are rejected. Disposal
stops intake, drains the pump, waits for active operations to leave their native-handle leases,
flushes accepted records, and disposes producer handles.

## Consumer processing

Ordinary consumers are at-least-once:

1. Polling feeds a bounded processing pipeline.
2. A batch processor invokes the handler in parallel or ordered by partition.
3. Each message is acknowledged only after its retry policy completes normally.
4. The owner commits the highest contiguous acknowledged offset per partition.

A crash, rebalance, bounded shutdown, or commit failure can replay a handler. Make external effects
idempotent.

## Retries and poison messages

`RetryMaxAttempts` includes the first attempt. Delays use exponential backoff from
`RetryInitialDelayMs`. `HandlerTimeoutMs` is cooperative: it cancels the handler token but cannot
forcibly stop code that ignores cancellation.

`StopConsumer`, the default, invokes the dead-letter handler after retries and then faults the
worker. The input offset is not advanced.

`ContinueAfterDeadLetter` invokes the dead-letter handler and treats successful dead-lettering as
handled, allowing the offset to advance. If the dead-letter destination is not atomic with the
offset commit, it must tolerate replay. Transactional workers impose a stricter same-transaction
dead-letter contract; see [transactional processing](transactional-processing.md).

## Rebalances

The native consumer is owned by one internal task. Polling, commits, pause/resume, and rebalance
callbacks remain on that owner path.

- Revoked partitions commit only their already-acknowledged contiguous prefix.
- Lost partitions are removed without committing because ownership may already have transferred.
- Work that finishes after ownership is relinquished may replay.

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

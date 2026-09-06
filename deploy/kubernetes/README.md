# Kubernetes deployment

KafkaHighThroughput is a library, not a standalone service. Deploy the application that references
the library. [`deployment.yaml`](deployment.yaml) is a starting template for a non-transactional
worker; replace its image, configuration, resource limits, and labels for your application.

The template contains a two-replica Deployment, HTTP health probes, a shutdown grace period, and a
PodDisruptionBudget. It intentionally does not install Kafka, create topics, supply credentials, or
expose the application outside the cluster.

## Application requirements

Expose separate process-liveness and Kafka-readiness endpoints:

```csharp
using Microsoft.AspNetCore.Diagnostics.HealthChecks;

builder.Services.AddKafkaHighThroughputHealthChecks();

app.MapHealthChecks("/health/live", new HealthCheckOptions
{
    Predicate = _ => false,
});
app.MapHealthChecks("/health/ready", new HealthCheckOptions
{
    Predicate = registration => registration.Tags.Contains("ready"),
});
```

Liveness should answer while Kafka is unavailable so Kubernetes does not create a restart loop.
Readiness should include the library's `ready` checks so an unhealthy Kafka path is removed from
service traffic.

Package the application as a Linux container, listen on port 8080, and publish the image to a
registry reachable by the cluster. Keep Kafka credentials in a Secret. Non-sensitive settings may
come from a ConfigMap or environment variables; .NET maps double underscores to configuration
sections, for example:

```yaml
env:
  - name: KafkaConsumerWorkers__Consumers__0__BootstrapServers
    value: kafka.kafka.svc.cluster.local:9092
  - name: KafkaConsumerWorkers__Consumers__0__GroupId
    value: orders-service
```

Do not use `localhost:9092` unless Kafka runs in the same pod.

## Deploy

1. Ensure Kafka is reachable from the target namespace and required topics exist.
2. Build and push the application image using an immutable version or digest.
3. Replace `example/kafka-worker:1.0.0` in `deployment.yaml`.
4. Add application configuration through ConfigMaps, Secrets, or your external configuration
   provider.
5. Validate and apply the manifest:

   ```bash
   kubectl apply --dry-run=server -f deploy/kubernetes/deployment.yaml
   kubectl apply -f deploy/kubernetes/deployment.yaml
   kubectl rollout status deployment/kafka-worker --timeout=2m
   ```

6. Inspect pods and logs:

   ```bash
   kubectl get pods -l app=kafka-worker
   kubectl logs deployment/kafka-worker --all-pods=true
   kubectl describe deployment kafka-worker
   ```

For local clusters, load the image into the cluster runtime or use a registry the cluster can pull
from.

## Verify the deployment

Check probes from outside the pod through a temporary port-forward:

```bash
kubectl port-forward deployment/kafka-worker 8080:8080
curl --fail http://127.0.0.1:8080/health/live
curl --fail http://127.0.0.1:8080/health/ready
```

Then test the Kafka data path rather than relying on health checks alone:

1. Produce records with unique IDs to every configured input topic.
2. Verify the expected database effect or output-topic records.
3. Confirm the consumer group advances its committed offsets and lag returns toward zero.
4. Confirm producer failure counters remain zero and application logs contain no delivery errors.
5. Compare input IDs with durable effects to detect missing or duplicate processing.

Test lifecycle behavior before production:

```bash
kubectl scale deployment/kafka-worker --replicas=3
kubectl delete pod -l app=kafka-worker --wait=false
kubectl rollout restart deployment/kafka-worker
kubectl rollout status deployment/kafka-worker --timeout=2m
```

During those operations, continue producing records and verify rebalances, committed offsets,
duplicate handling, readiness transitions, and shutdown duration. Also test broker unavailability,
invalid credentials, and a full downstream dependency.

## Shutdown budget

Kubernetes starts the pod termination countdown before running `preStop`. The sample allows 45
seconds total: five seconds for `preStop`, up to 30 seconds for application draining, and ten
seconds of close/flush margin. Configure the generic-host shutdown timeout to cover the same
budget.

Use the default `Graceful` consumer shutdown when a clean group leave and final revocation handling
matter most. Use `Bounded` when the pod deadline must not be exceeded even if native Kafka
`Close()` blocks. Bounded shutdown can leave assignments until session expiry and can replay
uncommitted input, so external effects must be idempotent.

## Transactional workers

The Deployment template is appropriate for ordinary at-least-once workers. A transactional worker
needs a stable, replica-unique transactional ID across restarts. Use a StatefulSet with stable pod
ordinals and derive the ID from the workload name and ordinal. Test it with `read_committed`
downstream consumers by killing a pod during processing and verifying that aborted output is never
visible and each committed input produces one committed output.

# Railway Demo Shape

Goal: show the full diagram with live example telemetry, not manually-set dashboard states.

## Services

- `web`: Fleet API, SSE realtime endpoint, dashboard
- `gateway`: public ingest endpoint for agent telemetry
- `simulator`: customer-cloud agent/controller stand-in
- `evaluator`: consumes raw telemetry and emits health states
- `materializer`: writes current health projection to PostgreSQL and emits stale states
- `notification-policy`: consumes state changes and creates notification jobs
- `notification-worker`: fake delivery sink for dashboard-visible notifications
- PostgreSQL service
- Kafka-compatible broker, preferably managed Redpanda/Kafka for the demo

## Simulator Behavior

The simulator represents customer-side agents/controllers running in customer clouds. It sends heartbeats every two seconds through the gateway for workloads across AWS, GCP, and Azure clusters.

- `api`: healthy
- `checkout`: degraded
- `billing`: down, then degraded, then recovered
- `worker`: stops reporting long enough to become stale, then recovers
- `search`: flaps between healthy, degraded, and down

## Required Environment

Set these consistently across services:

```text
DATABASE_URL=...
KAFKA_BROKERS=...
KAFKA_RETENTION_MS=21600000
KAFKA_RETENTION_BYTES=33554432
KAFKA_SEGMENT_MS=300000
KAFKA_SEGMENT_BYTES=16777216
GATEWAY_URL=https://<gateway-service>.up.railway.app
TENANT_API_KEYS=tenant-a:<secret>,tenant-b:<secret>,noisy:<secret>
RAW_TOPIC=raw-health-observations
HEALTH_TOPIC=workload-health
NOTIFICATION_JOBS_TOPIC=notification-jobs
```

Kafka does not delete records when consumers process them. Consumers commit offsets; broker storage is reclaimed only by topic retention. The demo topics use short time/byte retention and small segment rolling so old telemetry can be deleted promptly on a small Railway broker.

Useful broker checks from a Redpanda shell:

```sh
rpk topic list
rpk topic describe-storage raw-health-observations workload-health notification-jobs
rpk group list
rpk group describe health-evaluators health-materializers notification-policy notification-worker
rpk topic describe raw-health-observations workload-health notification-jobs --configs
```

Expose only `web` and `gateway`. Keep worker services private.

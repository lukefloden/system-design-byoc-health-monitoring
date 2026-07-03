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

Set `SIMULATOR_ENABLED=false` in Railway so it starts idle. The dashboard can turn telemetry on/off through the web service, which proxies to the private simulator control endpoint.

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
KAFKA_PARTITIONS=3
KAFKA_RETENTION_MS=7200000
KAFKA_RETENTION_BYTES=8388608
KAFKA_SEGMENT_MS=300000
KAFKA_SEGMENT_BYTES=4194304
GATEWAY_URL=https://<gateway-service>.up.railway.app
SIMULATOR_URL=http://<private-simulator-service>:3002
TENANT_API_KEYS=tenant-a:<secret>,tenant-b:<secret>,noisy:<secret>
RAW_TOPIC=raw-health-observations
HEALTH_TOPIC=workload-health
NOTIFICATION_JOBS_TOPIC=notification-jobs
SIMULATOR_ENABLED=false
```

Kafka does not delete records when consumers process them. Consumers commit offsets; broker storage is reclaimed only by topic retention. The demo topics use short time/byte retention, small segment rolling, and three partitions so old telemetry can be deleted promptly on a small Railway broker.

The Railway Kafka service also caps JVM heap with `KAFKA_HEAP_OPTS=-Xms128m -Xmx512m`. If memory is high while disk is low, suspect broker heap/native memory rather than queue backlog.

Useful broker checks from the Kafka service shell:

```sh
du -sh /tmp/kraft-combined-logs/*
kafka-topics.sh --bootstrap-server localhost:9092 --describe
kafka-configs.sh --bootstrap-server localhost:9092 --entity-type topics --entity-name raw-health-observations --describe
kafka-configs.sh --bootstrap-server localhost:9092 --entity-type topics --entity-name workload-health --describe
kafka-configs.sh --bootstrap-server localhost:9092 --entity-type topics --entity-name notification-jobs --describe
kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --all-groups
```

## Troubleshooting

### Dashboard shows "simulator unreachable"

The web service proxies simulator control via `SIMULATOR_URL`. If this env var is missing or wrong, the dashboard can't reach the simulator.

Fix: In Railway dashboard, go to your **web** service → Variables, and add:

```text
SIMULATOR_URL=https://<your-simulator-service>.up.railway.app
```

Or if using Railway private networking:

```text
SIMULATOR_URL=http://<simulator-service-name>:3002
```

The simulator service must also be deployed (not just the web service).

Expose only `web` and `gateway`. Keep worker services private.

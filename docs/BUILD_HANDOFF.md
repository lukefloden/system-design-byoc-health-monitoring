# Fleet Health Control Plane — System Design Notes

## Objective

Build a runnable prototype for a multi-tenant health-monitoring control plane. It should demonstrate how health observations travel from simulated customer Kubernetes environments to a live dashboard and notification pipeline.

The prototype must make these architectural properties visible and testable:

- Workload-keyed Kafka partitioning and consumer-group rebalancing.
- Health evaluation into application-friendly states.
- A durable current-state projection in PostgreSQL.
- Snapshot-first dashboard loading followed by SSE live updates.
- Explicit stale/unknown behavior when observations stop.
- Notification policy separated from notification delivery.
- Tenant isolation controls and a reproducible noisy-neighbor test.
- Observation-to-dashboard latency below five seconds under expected test load.

This is an educational integration prototype, not a production deployment.

## Agreed architecture

```mermaid
flowchart LR
    SIM["Agent simulator<br/>tenants, clusters, workloads"] --> G["Ingest gateway<br/>auth stub, validation,<br/>normalization, quotas"]

    subgraph Kafka["Kafka-compatible cluster"]
        RAW["raw-health-observations<br/>key: tenantId/clusterId/workloadId"]
        HEALTH["workload-health<br/>versioned evaluated state"]
        JOBS["notification-jobs<br/>durable delivery work"]
    end

    G --> RAW
    RAW --> EVAL["Health evaluator consumer group"]
    EVAL --> HEALTH

    HEALTH --> MAT["State materializer"]
    MAT --> PG["PostgreSQL<br/>current workload state"]

    PG --> API["Fleet API<br/>initial snapshot"]
    API --> UI["Dashboard"]

    HEALTH --> RT["Realtime service<br/>SSE"]
    RT --> UI

    HEALTH --> POLICY["Notification policy<br/>transition detection, dedupe,<br/>cooldown, flap suppression"]
    POLICY --> JOBS
    JOBS --> DELIVERY["Delivery worker"]
    DELIVERY --> SINK["Fake notification sink<br/>and optional Slack webhook"]
```

### Important decisions

1. **Kafka-compatible event streaming**
   - Use a bounded number of physical partitions.
   - Partition with a deterministic composite key:

     ```text
     tenantId + "/" + clusterId + "/" + workloadId
     ```

   - All observations for one workload must remain ordered.
   - Multiple evaluator replicas join one consumer group.
   - Kafka assigns partitions to evaluators; there is no permanent handler-per-workload or handler-per-partition deployment.

2. **No Redis initially**
   - PostgreSQL is the source of truth for current workload state.
   - Kafka is the durable event stream.
   - Browsers receive changes through SSE, not by connecting to Kafka or Redis.
   - Add Redis/NATS only if multi-replica realtime fan-out becomes a demonstrated bottleneck. It would be an ephemeral fan-out layer, not authoritative state.

3. **Avoid evaluator dual writes**
   - Evaluators publish health events to `workload-health`.
   - A materializer consumes that topic and idempotently upserts PostgreSQL.
   - Evaluators must not independently write PostgreSQL and publish the same result to Kafka.

4. **Snapshot plus stream**
   - Dashboard first calls the Fleet API for a consistent PostgreSQL snapshot.
   - It then consumes versioned SSE updates.
   - On reconnect or a detected version gap, reload the snapshot.
   - The browser never connects directly to PostgreSQL or Kafka.

5. **Notification policy and delivery are separate**
   - A health event does not automatically mean “send Slack.”
   - Policy evaluates state transitions, preferences, deduplication, cooldowns, and flapping.
   - Approved work is written to `notification-jobs`.
   - Delivery workers retry independently without blocking health evaluation.

## Suggested technology

Use a Bun/TypeScript monorepo unless the repository gains contrary instructions.

Suggested components:

```text
apps/
  simulator/
  gateway/
  evaluator/
  materializer/
  web/                 # Fleet API, SSE endpoint, and dashboard
  notification-policy/
  notification-worker/
packages/
  contracts/           # Event schemas and shared types
  kafka/
  database/
  observability/
tests/
  integration/
  load/
docs/
```

Recommended libraries:

- Kafka client: KafkaJS-compatible library known to work under Bun, or another maintained Bun-compatible Kafka client.
- Validation: Zod or equivalent runtime schema validation.
- API: Hono, Elysia, or another lightweight Bun-compatible framework.
- Database: PostgreSQL with explicit SQL migrations; use a lightweight typed client.
- UI: React/Vite or a small server-rendered UI. Avoid unnecessary framework complexity.
- Testing: Bun test plus Playwright for the browser path.
- Local infrastructure: Docker Compose with single-node Redpanda and PostgreSQL.

Before selecting libraries, verify current Bun compatibility and lock exact versions.

## Event contracts

Keep contracts in a shared package and validate at every process boundary.

### `RawHealthObservation`

Minimum fields:

```ts
type RawHealthObservation = {
  eventId: string;
  tenantId: string;
  clusterId: string;
  workloadId: string;
  sequence: number;
  observedAt: string;
  sentAt: string;
  desiredReplicas: number;
  readyReplicas: number;
  unavailableReplicas: number;
  restartCount: number;
  probeStatus: "passing" | "failing" | "unknown";
  errorRate: number;
  p95LatencyMs: number;
};
```

Gateway additions:

```ts
type IngestMetadata = {
  receivedAt: string;
  schemaVersion: 1;
};
```

Required validation:

- Tenant, cluster, and workload IDs are present and bounded.
- Sequence is a non-negative integer.
- Timestamps parse correctly.
- Replica counts and metrics remain within sensible bounds.
- Payload size is bounded.
- Auth is a prototype API-key stub mapped to a tenant; do not accept a caller-supplied tenant without verifying it.

### `WorkloadHealthEvaluated`

```ts
type WorkloadHealthEvaluated = {
  eventId: string;
  sourceEventId: string;
  tenantId: string;
  clusterId: string;
  workloadId: string;
  sequence: number;
  version: number;
  state: "initializing" | "healthy" | "degraded" | "down" | "stale";
  reasonCode: string;
  reason: string;
  observedAt: string;
  evaluatedAt: string;
  lastSeenAt: string;
};
```

The materializer must reject older workload versions and make replay safe:

```sql
INSERT ... ON CONFLICT (...) DO UPDATE
WHERE excluded.version > current_workload_health.version;
```

### `NotificationJob`

```ts
type NotificationJob = {
  jobId: string;
  tenantId: string;
  clusterId: string;
  workloadId: string;
  healthVersion: number;
  transition: {
    from: string;
    to: string;
  };
  reason: string;
  destination: {
    type: "fake" | "slack";
    target: string;
  };
  createdAt: string;
  attempt: number;
};
```

Use deterministic idempotency keys based on workload, health version, and destination.

## Health semantics

Do not use CPU or disk utilization alone to determine application health.

Initial prototype rules:

- `initializing`
  - Workload is known but no trustworthy health observation has been evaluated yet.
- `healthy`
  - Desired replicas are greater than zero.
  - Ready replicas equal desired replicas.
  - Probe passes.
  - Error rate and latency remain below configured degraded thresholds.
- `degraded`
  - Some capacity is ready, but ready replicas are below desired replicas; or
  - Probe passes while error rate/latency exceeds a degraded threshold; or
  - Restarts exceed a configured warning threshold.
- `down`
  - Desired replicas are greater than zero and ready replicas are zero; or
  - Probe has failed for the configured consecutive-observation threshold.
- `stale`
  - The control plane expected observations but has not received trustworthy data before the freshness deadline.

Suggested defaults:

```text
heartbeat interval: 2 seconds
stale threshold: configurable, initially 4.5 seconds
degraded error rate: 2%
down error rate: 20% after consecutive samples
degraded p95 latency: 1,000 ms
notification cooldown: 30 seconds
```

Every state must include an application-friendly explanation, for example:

- `Healthy — 3 of 3 instances are serving traffic`
- `Degraded — only 2 of 3 instances are ready`
- `Down — no instances are ready`
- `Stale — no report received for 4.7 seconds`

Thresholds are prototype defaults, not production recommendations.

## Stale-data implementation

Missing events do not naturally produce Kafka messages. Implement an explicit freshness mechanism.

Acceptable prototype:

- Materialized rows include `last_seen_at` and `state`.
- A stale-state worker periodically scans for non-stale rows whose `last_seen_at` exceeds the threshold.
- It publishes a versioned `stale` event to `workload-health`.
- The normal materializer and notification path process that event.
- A fresh later observation can transition the workload back to its evaluated state.

Avoid updating PostgreSQL directly from the stale worker; publish through the health topic to preserve one state-change path.

If evaluator-local timers are used instead, document partition rebalancing and state restoration behavior.

## PostgreSQL projection

Minimum table:

```sql
CREATE TABLE current_workload_health (
  tenant_id text NOT NULL,
  cluster_id text NOT NULL,
  workload_id text NOT NULL,
  version bigint NOT NULL,
  sequence bigint NOT NULL,
  state text NOT NULL,
  reason_code text NOT NULL,
  reason text NOT NULL,
  observed_at timestamptz NOT NULL,
  evaluated_at timestamptz NOT NULL,
  last_seen_at timestamptz NOT NULL,
  PRIMARY KEY (tenant_id, cluster_id, workload_id)
);
```

Add an index supporting fleet reads:

```sql
CREATE INDEX current_workload_health_tenant_state_idx
ON current_workload_health (tenant_id, state);
```

Optionally add:

- `notification_deliveries` for visible retry/idempotency behavior.
- `tenant_settings` for thresholds and notification destinations.
- `expected_workloads` if the simulator/control-plane inventory is modeled separately.

## Fleet API and realtime UI

Minimum HTTP endpoints:

```text
GET  /api/fleet?tenantId=...
GET  /api/fleet/events?tenantId=...       # SSE
POST /api/simulator/scenarios/...          # development/test only
GET  /healthz
GET  /readyz
```

Fleet response must contain:

- Workload identity.
- Current state.
- Human-readable reason.
- `observedAt`, `lastSeenAt`, and `version`.
- A server timestamp so the UI can present freshness.

Dashboard requirements:

- Tenant selector for the mock environment.
- Fleet summary counts by state.
- Workload list with state, reason, and freshness.
- Visible realtime connection state.
- Scenario controls for healthy, degraded, down, stale, recovery, and noisy tenant.
- Notification-delivery log.
- Do not expose Kubernetes terminology as the primary explanation.

SSE requirements:

- Authorize tenant scope.
- Send versioned workload events.
- Send periodic connection heartbeats.
- Reconnect automatically.
- Reload snapshot after gaps or uncertain recovery.
- Railway currently imposes a finite connection duration, so reconnect behavior is mandatory.

## Simulator

The simulator replaces real Kubernetes clusters.

It should support:

- Configurable tenant, cluster, and workload counts.
- Normal two-second heartbeats.
- Immediate state-change observations.
- Pausing one workload, cluster, or tenant.
- Duplicate events.
- Out-of-order sequences.
- Burst traffic from one tenant.
- Recovery after pause/failure.
- Deterministic seeded scenarios for tests.

Do not simulate only arbitrary CPU values. Generate readiness, replica, probe, error-rate, and latency signals that exercise health rules.

## Tenant isolation

The gateway is shared and can still suffer noisy neighbors even though Kafka and evaluators scale.

Prototype controls:

- Per-tenant request rate limit.
- Per-tenant concurrent request limit.
- Maximum batch and payload sizes.
- Kafka partition key includes workload identity.
- Per-tenant accepted/rejected/latency metrics.

Important:

- A physical Kafka partition per workload is not acceptable.
- A partition only by tenant prevents a large tenant from scaling across partitions.
- Use a bounded partition count and hash the composite workload key.
- One Kafka partition is assigned to one evaluator consumer within a consumer group at a time.
- One evaluator normally owns multiple partitions.

## Notification behavior

Notification policy should emit jobs only for meaningful transitions:

- `healthy → degraded`
- `healthy/degraded → down`
- any trustworthy state → `stale`
- unhealthy/stale → `healthy` recovery

Implement:

- Deterministic deduplication.
- Cooldown.
- Basic flap suppression.
- Recovery notifications.
- Retry with exponential backoff in delivery worker.
- Fake sink that records deliveries without requiring external credentials.

Slack is optional. If implemented, configure only through environment variables and never commit a webhook.

## Local development

Provide one command for infrastructure and one for applications, for example:

```bash
docker compose up -d
bun run dev
```

Local Compose should include:

- Single-node Redpanda.
- PostgreSQL.
- Optional Redpanda Console.

Provide scripts to:

- Create Kafka topics with a configurable partition count.
- Run database migrations.
- Seed tenants/workloads.
- Start a deterministic scenario.
- Reset local state.

Never use npm.

## Railway deployment

Prefer this deployment split:

- Existing `web` service: Fleet API, SSE, and dashboard.
- `gateway`
- `simulator`
- `evaluator`
- `materializer`
- `notification-policy`
- `notification-worker`
- Railway PostgreSQL service.
- Managed Kafka/Redpanda Cloud for the least operational friction.

An all-Railway single-node Redpanda service is acceptable for the demo, but:

- Configure advertised listeners carefully using Railway private DNS.
- Attach a persistent volume.
- Do not claim this tests Kafka broker high availability.

Use private Railway networking for internal services. Expose only the web service and ingest endpoint as needed.

## Required tests

### Unit

- Health rules for every state and boundary.
- Human-readable reasons.
- Partition key stability.
- Schema validation.
- Version/idempotency handling.
- Notification transition, cooldown, dedupe, and flap logic.

### Integration

1. Observation reaches PostgreSQL with correct state.
2. Duplicate observation does not create a newer state.
3. Older sequence/version cannot overwrite newer state.
4. Stopped heartbeat becomes `stale`.
5. Fresh observation recovers from `stale`.
6. Health transition produces one notification job.
7. Delivery retry does not duplicate successful delivery.
8. Evaluator restart reprocesses safely.

### End-to-end

1. Dashboard loads a PostgreSQL snapshot.
2. A simulated transition appears through SSE without page reload.
3. Observation-to-dashboard latency is recorded and remains below five seconds.
4. SSE disconnect/reconnect recovers without regressing state.
5. A state gap forces snapshot refresh.

### Load and failure

1. Run multiple evaluator replicas and demonstrate Kafka partition assignment.
2. Kill one evaluator and show partition rebalancing.
3. Flood one tenant while measuring another tenant's latency.
4. Verify per-tenant rate limiting and bounded payload rejection.
5. Stop the materializer, accumulate backlog, restart it, and verify replay.

Expose timestamps at each stage to calculate:

```text
gateway_received_at
evaluated_at
materialized_at
dashboard_received_at
notification_delivered_at
```

## Acceptance criteria

- A fresh clone can start locally from documented commands.
- The dashboard visibly demonstrates all five states.
- Dashboard transitions normally arrive in under five seconds.
- Stale state is distinct from down and initial loading.
- PostgreSQL survives consumer replay without state regression.
- Evaluator replicas visibly rebalance partitions after failure.
- A noisy tenant cannot consume unbounded gateway capacity.
- Notification flapping does not create one delivery per observation.
- No browser connects directly to Kafka/PostgreSQL.
- Redis is not required.
- No committed secrets.
- Railway deployment steps are documented and reproducible.

## Suggested implementation order

1. Scaffold Bun workspace, formatting, linting, tests, and shared contracts.
2. Add local Redpanda/PostgreSQL Compose infrastructure.
3. Implement gateway and simulator.
4. Implement evaluator and health rules.
5. Implement materializer and PostgreSQL migration.
6. Implement Fleet API and dashboard snapshot.
7. Add SSE live updates and reconnect/gap behavior.
8. Add stale worker.
9. Add notification policy, jobs topic, worker, and fake sink.
10. Add integration, browser, rebalancing, and noisy-neighbor tests.
11. Add Railway service configuration and deploy incrementally.

Keep every step runnable. Prefer vertical tracer slices over building all service skeletons before proving one event can reach the dashboard.

## Open decisions

Resolve before or during implementation:

- Exact Bun-compatible Kafka client.
- Managed Kafka/Redpanda Cloud versus single-node Redpanda on Railway.
- Whether the web service independently consumes the health topic or uses a dedicated realtime bridge.
- Exact state-transition persistence strategy inside the evaluator.
- Authentication depth beyond the tenant API-key stub.
- Expected local/load-test workload count.

Document consequential decisions in `docs/decisions/`.


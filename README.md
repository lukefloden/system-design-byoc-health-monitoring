# BYOC Health Monitoring System Design Exploration

Runnable exploration of a multi-tenant health-monitoring control plane for workloads deployed across customer-owned cloud environments.

The project will demonstrate:

- Workload-keyed Kafka partitioning and evaluator consumer groups.
- Health states designed for application developers.
- Explicit stale-data handling.
- PostgreSQL current-state materialization.
- Snapshot-first dashboard loading with SSE updates.
- Notification deduplication, cooldowns, and delivery retries.
- Noisy-neighbor controls and failure testing.
- Observation-to-dashboard updates in under five seconds.

## Architecture

```mermaid
flowchart LR
    A["Customer agent simulator"] --> G["Ingest gateway"]

    subgraph Kafka["Kafka-compatible event streaming"]
        RAW["Raw health observations"]
        HEALTH["Evaluated workload health"]
        JOBS["Notification jobs"]
    end

    G --> RAW
    RAW --> E["Health evaluators"]
    E --> HEALTH

    HEALTH --> M["State materializer"]
    M --> PG["PostgreSQL"]
    PG --> API["Fleet API"]
    API --> UI["Dashboard"]

    HEALTH --> RT["SSE service"]
    RT --> UI

    HEALTH --> NP["Notification policy"]
    NP --> JOBS
    JOBS --> NW["Delivery workers"]
    NW --> DEST["Fake sink / Slack"]
```

Kafka is the durable event stream. PostgreSQL stores the current workload projection. Redis is intentionally omitted until realtime fan-out demonstrates a concrete need.

## Status

Planning and infrastructure setup. Application implementation has not started.

See [the build handoff](docs/BUILD_HANDOFF.md) for event contracts, health semantics, service boundaries, implementation order, Railway context, and acceptance tests.

## Intended stack

- Bun and TypeScript
- Kafka-compatible broker, initially Redpanda locally
- PostgreSQL
- SSE for live dashboard updates
- Docker Compose for local infrastructure
- Railway for hosted integration testing

## Core health states

- `initializing`
- `healthy`
- `degraded`
- `down`
- `stale`

`stale` means the control plane cannot currently verify workload health. It must remain distinct from both `down` and initial UI loading.


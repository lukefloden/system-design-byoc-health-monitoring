# Fleet Health Control Plane

Runnable exploration of a multi-tenant health-monitoring control plane for workloads deployed across customer-owned cloud environments.


<table>
<tr>
<td align="center">
<img width="420" alt="Control Plane Monitoring Dashboard" src="https://github.com/user-attachments/assets/4ebb08a4-f48c-45f0-bffd-61e8a5da04df" />
<br><em>Control Plane Monitoring Dashboard</em>
</td>
<td align="center">
<img width="420" alt="Railway Canvas" src="https://github.com/user-attachments/assets/8b3b97d6-1831-422a-ac83-69449cd33950" />
<br><em>Railway Canvas</em>
</td>
</tr>
</table>


The project demonstrates:

- Workload-keyed Kafka partitioning and evaluator consumer groups.
- Vendor fleet view across multiple clouds, clusters, and workloads.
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

Runnable local tracer slice. The project includes the gateway, evaluator, materializer/stale worker, Fleet API, SSE dashboard, simulator controls, notification policy, fake notification worker, local Redpanda/PostgreSQL Compose file, and core unit tests.

See [the system design notes](docs/BUILD_HANDOFF.md) for event contracts, health semantics, service boundaries, implementation order, Railway context, and acceptance tests.

## Intended stack

- Bun and TypeScript
- Kafka-compatible broker, initially Redpanda locally
- PostgreSQL
- SSE for live dashboard updates
- Docker Compose for local infrastructure
- Railway for hosted integration testing

## Local Run

```bash
bun install
bun run infra:up
bun run topics:create
bun run db:migrate
bun run dev
```

Open <http://localhost:3000>. `bun run dev` starts the control plane and an idle customer-cloud agent simulator. Use the dashboard `simulation on/off` control to start or pause continuous telemetry.

Useful commands:

```bash
bun run scenario degraded tenant-a
bun run scenario down tenant-a
bun run scenario recovery tenant-a
bun run test
bun run check
```

The `dev` script starts:

- `gateway` on port `3001`
- `web` on port `3000`
- evaluator consumer group
- materializer plus stale worker
- notification policy consumer
- fake notification worker
- customer-cloud agent simulator

The simulator behaves like the customer-side controller from the architecture diagram when enabled:

- `api` stays healthy
- `checkout` stays degraded
- `billing` cycles down → degraded → healthy
- `worker` pauses reports long enough to become stale, then recovers
- `search` flaps between healthy, degraded, and down

For Railway, deploy the simulator as its own service with `SIMULATOR_ENABLED=false`, `GATEWAY_URL`, and `TENANT_API_KEYS`. It represents customer-side agents/controllers running in customer clouds and sending heartbeats through the ingest gateway only when enabled from the dashboard.

## Core health states

- `initializing`
- `healthy`
- `degraded`
- `down`
- `stale`

`stale` means the control plane cannot currently verify workload health. It must remain distinct from both `down` and initial UI loading.

## Railway deployment

How this project was deployed on Railway (services, settings, environment variable names, volumes) and how to redeploy it elsewhere: [docs/railway.md](docs/railway.md).

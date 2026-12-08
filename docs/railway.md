# Railway deployment: system-design-exploration-byoc

This document records how the Fleet Health Control Plane was deployed on Railway, so it can be redeployed somewhere else later. It was written on 2026-12-08 from a read-only check of the Railway account and the files in this repository. Environment variables are listed by name only.

**Which repo Railway deploys from:** the Railway project `system-design-exploration-byoc` is linked to the **archived** GitHub repository `lukefloden/system-design-exploration-byoc` (Railway still records it under the old owner name, `bionboy/system-design-exploration-byoc`). This repository, `lukefloden/system-design-byoc-health-monitoring`, is the active public copy. The differences between the two are listed below.

## What the project does

The project (README title: "Fleet Health Control Plane") is a runnable exploration of a multi-tenant health-monitoring control plane for workloads that run in customer-owned clouds.

- A **simulator** stands in for customer-side agents. It sends heartbeats for workloads across AWS, GCP and Azure clusters.
- The **gateway** is the ingest endpoint. It receives telemetry and publishes it to the Kafka topic `raw-health-observations`.
- The **evaluator** consumes raw observations and publishes evaluated health states to `workload-health`.
- The **materializer** writes the current health of each workload to PostgreSQL and marks workloads that stop reporting as `stale`.
- The **notification-policy** service turns state changes into notification jobs on `notification-jobs`, with deduplication and cooldowns.
- The **notification-worker** is a fake delivery sink. It reports dispatches back to the web service.
- The **web** service serves the dashboard, the Fleet API and Server-Sent Events (SSE) live updates.

All app services are Bun + TypeScript (Hono) in one monorepo: `apps/*` for services and `packages/*` for shared code (`contracts`, `database`, `kafka`). Locally, `docker-compose.yml` runs PostgreSQL 16 and Redpanda.

## Differences between this repo and the archived repo

The application code (`apps/`, `packages/`, `docker-compose.yml`) is identical in both repositories. The differences are in Railway tooling and docs:

| File | Archived repo (`lukefloden/system-design-exploration-byoc`) | This repo (`lukefloden/system-design-byoc-health-monitoring`) | Matters for redeploying? |
|---|---|---|---|
| `.railway/railway.ts` | GitHub source defaults to the placeholder `your-org/fleet-health-control-plane`; no start command on `kafka` | GitHub source defaults to `lukefloden/system-design-byoc-health-monitoring`; `kafka` has `start: "/etc/kafka/docker/run"`, which matches the live Railway setting | Yes. Use this repo's version if you recreate the project from the IaC file. |
| `scripts/railway-pause.sh` | Pauses all services in one loop | Pauses app services first, waits (default 15 s), then pauses Kafka and Postgres; tolerates services that are already stopped | Only if you reuse the scripts on Railway |
| `scripts/railway-resume.sh` | Scaled services back up by region, which ran into the plan's single-region limit | Redeploys each service from source, brings infrastructure up first and waits for it to become healthy | Only if you reuse the scripts on Railway |
| `.env.example` | No Railway helper variables | Adds `RAILWAY_DEMO_PROJECT_ID`, `RAILWAY_DEMO_ENVIRONMENT` and `RAILWAY_GITHUB_REPO` for the pause/resume scripts | No |
| `README.md` | Says the checkout is outdated and points here | Public README with screenshots | No |

## Current state on Railway (2026-12-08)

- All 9 services are **Offline**. Nothing is running.
- App deployment attempts on 2026-07-07 **failed** with: "Your plan can only deploy to a single region. Please upgrade to Pro". The account is on the Hobby plan.
- The newest deployment record for every service (2026-07-07) is `REMOVED`.
- Cost: about $0.03 in the current billing period and $0.03 in the previous one, mostly from the two volumes.

## Railway layout

| Item | Value |
|---|---|
| Project | `system-design-exploration-byoc` (created 2026-07-02) |
| Environment | `production` (the only one) |
| Region | `us-east4-eqdc4a` for every service |
| Repo linked to app services | archived `lukefloden/system-design-exploration-byoc`, branch `main` |
| Cron schedules | none |

### Services

All seven app services share the same repo, branch and builder. None has a root directory, a build command or a Dockerfile; Railpack detects Bun from `package.json` and `bun.lock`. Each app service has its own start command that runs its entry file directly with Bun, and its own watch patterns so a push only rebuilds the services whose files changed.

| Service | Source | Start command | Healthcheck | Public domain |
|---|---|---|---|---|
| `web` | GitHub repo, `main` | `bun run apps/web/src/index.ts` | `/healthz` (timeout 120 s) | `https://web-production-4b2d3.up.railway.app` |
| `gateway` | GitHub repo, `main` | `bun run apps/gateway/src/index.ts` | `/healthz` (timeout 120 s) | none |
| `evaluator` | GitHub repo, `main` | `bun run apps/evaluator/src/index.ts` | none | none |
| `materializer` | GitHub repo, `main` | `bun run apps/materializer/src/index.ts` | none | none |
| `simulator` | GitHub repo, `main` | `bun run apps/simulator/src/index.ts` | none | none |
| `notification-policy` | GitHub repo, `main` | `bun run apps/notification-policy/src/index.ts` | none | none |
| `notification-worker` | GitHub repo, `main` | `bun run apps/notification-worker/src/index.ts` | none | none |
| `kafka` | Docker image `apache/kafka:3.7.0` | `/etc/kafka/docker/run` | none | none |
| `postgres` | Docker image `ghcr.io/railwayapp-templates/postgres-ssl:18` (Railway Postgres template) | image default | none | none |

Other settings: 1 replica per service, restart policy `ON_FAILURE` (max 10 retries) on the app services, sleep mode off.

Watch patterns per app service (from the live Railway config and `.railway/railway.ts`):

| Service | Watch patterns |
|---|---|
| `web` | `apps/web/**`, `packages/contracts/**`, `packages/database/**`, `packages/kafka/**`, `package.json`, `bun.lock`, `tsconfig.json` |
| `gateway` | `apps/gateway/**`, `packages/contracts/**`, `packages/kafka/**`, `package.json`, `bun.lock`, `tsconfig.json` |
| `evaluator` | `apps/evaluator/**`, `packages/contracts/**`, `packages/kafka/**`, `package.json`, `bun.lock`, `tsconfig.json` |
| `materializer` | `apps/materializer/**`, `packages/contracts/**`, `packages/database/**`, `packages/kafka/**`, `package.json`, `bun.lock`, `tsconfig.json` |
| `simulator` | `apps/simulator/**`, `packages/contracts/**`, `packages/database/**`, `package.json`, `bun.lock`, `tsconfig.json` |
| `notification-policy` | `apps/notification-policy/**`, `packages/contracts/**`, `packages/database/**`, `packages/kafka/**`, `package.json`, `bun.lock`, `tsconfig.json` |
| `notification-worker` | `apps/notification-worker/**`, `packages/contracts/**`, `packages/database/**`, `packages/kafka/**`, `package.json`, `bun.lock`, `tsconfig.json` |

On Railway's canvas, `gateway`, `evaluator`, `materializer`, `simulator`, `notification-policy` and `notification-worker` are grouped as "Control plane workers".

### Ports and internal networking

- `web` listens on `PORT` (set to `3000`), `gateway` on `PORT` (set to `3001`), `simulator` on `SIMULATOR_PORT` (`3002`).
- Services reach each other over Railway private networking, using hostnames of the form `<service>.railway.internal`: Kafka on port 9092, gateway on 3001, simulator on 3002, web on 3000.
- The design notes (`docs/RAILWAY_DEMO.md`) say to expose only `web` and `gateway`. In practice only `web` got a public domain; `gateway` has none.

### Config in the repository

- There is no `railway.json` or `railway.toml`.
- `.railway/railway.ts` is Railway infrastructure-as-code. It defines all 9 services, the Kafka volume, the per-service start commands, healthchecks, watch patterns and environment variables. `.railway/README.md` explains `railway config plan` / `apply`.
- `.railway/railway.ts` sets two variables that are **not** in the live Railway variable lists: `NOTIFICATION_REALTIME_GROUP_ID` on `web` and `NOTIFICATION_CENTER_URL` on `notification-worker`. The code has defaults for both, and the notification worker's default points at localhost, so set `NOTIFICATION_CENTER_URL` to the web service's internal address when redeploying.
- `scripts/railway-pause.sh` and `scripts/railway-resume.sh` pause and resume the demo services on Railway.

## Environment variables (names only)

Shared by all seven app services:

`DATABASE_URL`, `KAFKA_BROKERS`, `RAW_TOPIC`, `HEALTH_TOPIC`, `NOTIFICATION_JOBS_TOPIC`, `KAFKA_PARTITIONS`, `KAFKA_RETENTION_MS`, `KAFKA_RETENTION_BYTES`, `KAFKA_SEGMENT_MS`, `KAFKA_SEGMENT_BYTES`, `TENANT_API_KEYS`, `STALE_THRESHOLD_MS`, `NOTIFICATION_COOLDOWN_MS`

Service-specific:

| Service | Additional variable names |
|---|---|
| `gateway` | `PORT` |
| `web` | `PORT`, `GATEWAY_URL`, `SIMULATOR_URL`, `REALTIME_GROUP_ID` |
| `evaluator` | `EVALUATOR_GROUP_ID` |
| `materializer` | `MATERIALIZER_GROUP_ID` |
| `simulator` | `GATEWAY_URL`, `SIMULATOR_ENABLED`, `SIMULATOR_PORT`, `SIM_CLOUDS`, `SIM_CLUSTERS`, `SIM_HEARTBEAT_MS`, `SIM_TENANTS` |
| `notification-policy` | `NOTIFICATION_POLICY_GROUP_ID` |
| `notification-worker` | `NOTIFICATION_WORKER_GROUP_ID` |

Infrastructure services:

| Service | Variable names |
|---|---|
| `kafka` | `KAFKA_NODE_ID`, `KAFKA_PROCESS_ROLES`, `KAFKA_LISTENERS`, `KAFKA_ADVERTISED_LISTENERS`, `KAFKA_CONTROLLER_LISTENER_NAMES`, `KAFKA_LISTENER_SECURITY_PROTOCOL_MAP`, `KAFKA_CONTROLLER_QUORUM_VOTERS`, `KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR`, `KAFKA_OFFSETS_TOPIC_NUM_PARTITIONS`, `KAFKA_AUTO_CREATE_TOPICS_ENABLE`, `KAFKA_NUM_PARTITIONS`, `KAFKA_LOG_CLEANUP_POLICY`, `KAFKA_LOG_RETENTION_MS`, `KAFKA_LOG_RETENTION_BYTES`, `KAFKA_LOG_SEGMENT_MS`, `KAFKA_LOG_SEGMENT_BYTES`, `KAFKA_LOG_RETENTION_CHECK_INTERVAL_MS`, `KAFKA_HEAP_OPTS` |
| `postgres` | `DATABASE_URL`, `PGDATA`, `PGDATABASE`, `PGHOST`, `PGPASSWORD`, `PGPORT`, `PGUSER`, `POSTGRES_DB`, `POSTGRES_PASSWORD`, `POSTGRES_USER`, `RAILWAY_DEPLOYMENT_DRAINING_SECONDS`, `SSL_CERT_DAYS` |

Notes:

- In `.railway/railway.ts`, the app services' `DATABASE_URL` points at the Postgres service and `KAFKA_BROKERS` points at the Kafka service over private networking. The live values were not read, so it is not confirmed that the live variables are set up the same way.
- `.env.example` lists every app variable with local development defaults.
- The Kafka service is a single-node KRaft broker (`KAFKA_PROCESS_ROLES=broker,controller`), with auto-created topics disabled, short retention and a capped JVM heap (`KAFKA_HEAP_OPTS`). The settings are in `.railway/railway.ts`.

## Databases and volumes

| Store | Type / version | Volume | Mount path | Size |
|---|---|---|---|---|
| `postgres` | Railway Postgres template, image `postgres-ssl:18` | `postgres-volume` | `/var/lib/postgresql/data` | 5 GB provisioned, ~0.17 GB used |
| `kafka` | `apache/kafka:3.7.0`, single-node KRaft | `kafka-data` | `/tmp/kraft-combined-logs` | 2 GB provisioned, ~0.03 GB used |

- Neither volume has backups or a backup schedule on Railway (checked 2026-12-08).
- "Used" comes from Railway's disk-usage metric and includes filesystem overhead, so it is approximate.
- The database schema (`packages/database/src/index.ts`, applied by `bun run db:migrate`) defines three tables: `current_workload_health`, `notification_state`, `notification_deliveries`.
- `bun run topics:create` (`scripts/create-topics.ts`) creates three Kafka topics: `raw-health-observations`, `workload-health`, `notification-jobs` (3 partitions each, replication factor 1). Auto-creation is off on the broker, so the topics must be created explicitly.

## Cron schedules

None. No service has a cron schedule.

## Domains

- `web`: `https://web-production-4b2d3.up.railway.app` (Railway-generated).
- No custom domains, and no public domains on any other service. No TCP proxies.

## Data backup

Postgres and Kafka volumes are left intact on Railway (offline) and were not dumped; they will not be deleted without Luke's approval.

## How to redeploy elsewhere

Nothing here depends on Railway-specific features except private networking hostnames and the Railway Postgres template. The app is plain Bun HTTP servers plus KafkaJS and `pg`. Use this repository as the source.

### What to provision

1. **PostgreSQL 16 or newer** (Railway ran 18). One small database is enough; the data is well under 1 GB.
2. **A Kafka-compatible broker.** Options: Apache Kafka 3.7 in KRaft mode (as on Railway), Redpanda (what `docker-compose.yml` uses locally), or a managed service. If the broker needs SASL, the Kafka client supports `KAFKA_SASL_MECHANISM`, `KAFKA_USERNAME` and `KAFKA_PASSWORD`.
3. **Seven Bun services** from this repo, each started with its start command from the table above. There is no Dockerfile in the repo, so either use a platform that builds Bun apps automatically (Railpack, Nixpacks) or add a small Dockerfile based on `oven/bun`.

### Order

1. Start PostgreSQL and the broker.
2. Set `DATABASE_URL` and `KAFKA_BROKERS` (plus the topic and tuning variables) and run `bun run db:migrate` and `bun run topics:create` once.
3. Start `gateway`.
4. Start the workers: `evaluator`, `materializer`, `notification-policy`, `notification-worker`.
5. Start `simulator` with `SIMULATOR_ENABLED=false` (the dashboard turns it on).
6. Start `web` last, with `GATEWAY_URL` and `SIMULATOR_URL` pointing at the gateway and simulator over the internal network.
7. Expose `web` publicly (and `gateway` if outside agents should send telemetry). Keep the workers private.

### Platform notes

- **Docker Compose / a VM:** simplest. Extend `docker-compose.yml` with the seven app services, all sharing the same env file. Good for a single-host demo.
- **Fly.io:** one Fly app per service, or one app with process groups. Use Fly Postgres (or another managed Postgres) and run Kafka/Redpanda as a Fly app with a volume, or use a managed Kafka. Fly private networking replaces Railway private networking.
- **Cloudflare:** this project is **not** being migrated to Cloudflare. It would be a poor fit as-is: the workers are long-running Kafka consumers, and Cloudflare Queues is not Kafka. Running it there would mean replacing Kafka with another queue or hosting the broker elsewhere, and moving Postgres to a Cloudflare-reachable database.

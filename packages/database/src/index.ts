import pg from "pg";
import type { HealthState, NotificationJob, WorkloadHealthEvaluated } from "@byoc/contracts";

const { Pool } = pg;

export const pool = new Pool({
  connectionString: process.env.DATABASE_URL ?? "postgres://postgres:postgres@localhost:5432/byoc_health",
});

export type FleetRow = {
  tenantId: string;
  cloudId: string;
  clusterId: string;
  workloadId: string;
  version: number;
  sequence: number;
  state: HealthState;
  reasonCode: string;
  reason: string;
  observedAt: string;
  evaluatedAt: string;
  lastSeenAt: string;
  materializedAt: string;
};

export async function migrate() {
  await pool.query(`
    CREATE TABLE IF NOT EXISTS current_workload_health (
      tenant_id text NOT NULL,
      cloud_id text NOT NULL,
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
      materialized_at timestamptz NOT NULL DEFAULT now(),
      PRIMARY KEY (tenant_id, cloud_id, cluster_id, workload_id)
    );

    ALTER TABLE current_workload_health ADD COLUMN IF NOT EXISTS cloud_id text NOT NULL DEFAULT 'aws';
    ALTER TABLE current_workload_health DROP CONSTRAINT IF EXISTS current_workload_health_pkey;
    ALTER TABLE current_workload_health ADD PRIMARY KEY (tenant_id, cloud_id, cluster_id, workload_id);

    CREATE INDEX IF NOT EXISTS current_workload_health_tenant_state_idx
    ON current_workload_health (tenant_id, state);

    CREATE TABLE IF NOT EXISTS notification_state (
      tenant_id text NOT NULL,
      cloud_id text NOT NULL,
      cluster_id text NOT NULL,
      workload_id text NOT NULL,
      last_health_version bigint NOT NULL,
      last_state text NOT NULL,
      last_notified_at timestamptz,
      flap_count integer NOT NULL DEFAULT 0,
      updated_at timestamptz NOT NULL DEFAULT now(),
      PRIMARY KEY (tenant_id, cloud_id, cluster_id, workload_id)
    );

    ALTER TABLE notification_state ADD COLUMN IF NOT EXISTS cloud_id text NOT NULL DEFAULT 'aws';
    ALTER TABLE notification_state DROP CONSTRAINT IF EXISTS notification_state_pkey;
    ALTER TABLE notification_state ADD PRIMARY KEY (tenant_id, cloud_id, cluster_id, workload_id);

    CREATE TABLE IF NOT EXISTS notification_deliveries (
      job_id text PRIMARY KEY,
      tenant_id text NOT NULL,
      cloud_id text NOT NULL,
      cluster_id text NOT NULL,
      workload_id text NOT NULL,
      health_version bigint NOT NULL,
      destination_type text NOT NULL,
      destination_target text NOT NULL,
      delivered_at timestamptz NOT NULL DEFAULT now(),
      attempt integer NOT NULL,
      status text NOT NULL,
      reason text NOT NULL
    );

    ALTER TABLE notification_deliveries ADD COLUMN IF NOT EXISTS cloud_id text NOT NULL DEFAULT 'aws';
    ALTER TABLE notification_deliveries ADD COLUMN IF NOT EXISTS transition_from text;
    ALTER TABLE notification_deliveries ADD COLUMN IF NOT EXISTS transition_to text;
  `);
}

export async function upsertCurrentHealth(event: WorkloadHealthEvaluated) {
  const result = await pool.query(
    `
      INSERT INTO current_workload_health (
        tenant_id, cloud_id, cluster_id, workload_id, version, sequence, state,
        reason_code, reason, observed_at, evaluated_at, last_seen_at, materialized_at
      ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, now())
      ON CONFLICT (tenant_id, cloud_id, cluster_id, workload_id) DO UPDATE SET
        version = EXCLUDED.version,
        sequence = EXCLUDED.sequence,
        state = EXCLUDED.state,
        reason_code = EXCLUDED.reason_code,
        reason = EXCLUDED.reason,
        observed_at = EXCLUDED.observed_at,
        evaluated_at = EXCLUDED.evaluated_at,
        last_seen_at = EXCLUDED.last_seen_at,
        materialized_at = now()
      WHERE EXCLUDED.version > current_workload_health.version
      RETURNING version
    `,
    [
      event.tenantId,
      event.cloudId,
      event.clusterId,
      event.workloadId,
      event.version,
      event.sequence,
      event.state,
      event.reasonCode,
      event.reason,
      event.observedAt,
      event.evaluatedAt,
      event.lastSeenAt,
    ],
  );

  return result.rowCount === 1;
}

export async function listFleet(tenantId: string): Promise<FleetRow[]> {
  const result = await pool.query(
    `
      SELECT tenant_id, cloud_id, cluster_id, workload_id, version, sequence, state, reason_code, reason,
        observed_at, evaluated_at, last_seen_at, materialized_at
      FROM current_workload_health
      WHERE tenant_id = $1
      ORDER BY cloud_id, cluster_id, workload_id
    `,
    [tenantId],
  );

  return result.rows.map((row) => ({
    tenantId: row.tenant_id,
    cloudId: row.cloud_id,
    clusterId: row.cluster_id,
    workloadId: row.workload_id,
    version: Number(row.version),
    sequence: Number(row.sequence),
    state: row.state,
    reasonCode: row.reason_code,
    reason: row.reason,
    observedAt: row.observed_at.toISOString(),
    evaluatedAt: row.evaluated_at.toISOString(),
    lastSeenAt: row.last_seen_at.toISOString(),
    materializedAt: row.materialized_at.toISOString(),
  }));
}

export async function findStaleCandidates(staleThresholdMs: number) {
  const result = await pool.query(
    `
      SELECT tenant_id, cloud_id, cluster_id, workload_id, version, sequence, observed_at, last_seen_at
      FROM current_workload_health
      WHERE state != 'stale'
        AND last_seen_at < now() - ($1::text || ' milliseconds')::interval
      ORDER BY last_seen_at ASC
      LIMIT 100
    `,
    [staleThresholdMs],
  );

  return result.rows.map((row) => ({
    tenantId: row.tenant_id,
    cloudId: row.cloud_id,
    clusterId: row.cluster_id,
    workloadId: row.workload_id,
    version: Number(row.version),
    sequence: Number(row.sequence),
    observedAt: row.observed_at.toISOString(),
    lastSeenAt: row.last_seen_at.toISOString(),
  }));
}

export async function countDeliveries(tenantId: string) {
  const result = await pool.query(
    `SELECT COUNT(*)::int AS total FROM notification_deliveries WHERE tenant_id = $1`,
    [tenantId],
  );
  return Number(result.rows[0]?.total ?? 0);
}

export async function listDeliveriesSince(tenantId: string, sinceIso: string) {
  const result = await pool.query(
    `
      SELECT job_id, tenant_id, cloud_id, cluster_id, workload_id, health_version, destination_type,
        destination_target, delivered_at, attempt, status, reason, transition_from, transition_to
      FROM notification_deliveries
      WHERE tenant_id = $1 AND delivered_at > $2::timestamptz
      ORDER BY delivered_at ASC
    `,
    [tenantId, sinceIso],
  );

  return result.rows.map((row) => ({
    jobId: row.job_id,
    tenantId: row.tenant_id,
    cloudId: row.cloud_id,
    clusterId: row.cluster_id,
    workloadId: row.workload_id,
    healthVersion: Number(row.health_version),
    destination: { type: row.destination_type, target: row.destination_target },
    deliveredAt: row.delivered_at.toISOString(),
    attempt: row.attempt,
    status: row.status,
    reason: row.reason,
    transition:
      row.transition_from && row.transition_to
        ? { from: row.transition_from, to: row.transition_to }
        : undefined,
  }));
}

export async function listDeliveries(tenantId: string) {
  const result = await pool.query(
    `
      SELECT job_id, tenant_id, cloud_id, cluster_id, workload_id, health_version, destination_type,
        destination_target, delivered_at, attempt, status, reason, transition_from, transition_to
      FROM notification_deliveries
      WHERE tenant_id = $1
      ORDER BY delivered_at DESC
      LIMIT 50
    `,
    [tenantId],
  );

  return result.rows.map((row) => ({
    jobId: row.job_id,
    tenantId: row.tenant_id,
    cloudId: row.cloud_id,
    clusterId: row.cluster_id,
    workloadId: row.workload_id,
    healthVersion: Number(row.health_version),
    destination: { type: row.destination_type, target: row.destination_target },
    deliveredAt: row.delivered_at.toISOString(),
    attempt: row.attempt,
    status: row.status,
    reason: row.reason,
    transition:
      row.transition_from && row.transition_to
        ? { from: row.transition_from, to: row.transition_to }
        : undefined,
  }));
}

export async function recordDelivery(job: NotificationJob, status: "delivered" | "failed") {
  await pool.query(
    `
      INSERT INTO notification_deliveries (
        job_id, tenant_id, cloud_id, cluster_id, workload_id, health_version, destination_type,
        destination_target, attempt, status, reason, transition_from, transition_to
      ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
      ON CONFLICT (job_id) DO NOTHING
    `,
    [
      job.jobId,
      job.tenantId,
      job.cloudId,
      job.clusterId,
      job.workloadId,
      job.healthVersion,
      job.destination.type,
      job.destination.target,
      job.attempt,
      status,
      job.reason,
      job.transition.from,
      job.transition.to,
    ],
  );
}

export async function resetDatabase() {
  await pool.query("TRUNCATE current_workload_health, notification_state, notification_deliveries");
}

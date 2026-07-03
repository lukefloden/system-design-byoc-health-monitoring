import { notificationJobSchema, workloadHealthEvaluatedSchema, workloadKey, type HealthState } from "@byoc/contracts";
import { migrate, pool } from "@byoc/database";
import { createConsumer, createProducer, parseMessage, topics } from "@byoc/kafka";

await migrate();

const groupId = process.env.NOTIFICATION_POLICY_GROUP_ID ?? "notification-policy";
const cooldownMs = Number(process.env.NOTIFICATION_COOLDOWN_MS ?? 30_000);
const consumer = await createConsumer("notification-policy", groupId, topics.health);
const producer = await createProducer("notification-policy");

await consumer.run({
  eachMessage: async (payload) => {
    const event = workloadHealthEvaluatedSchema.parse(parseMessage(payload));
    const previous = await pool.query(
      `SELECT last_health_version, last_state, last_notified_at, flap_count
       FROM notification_state
       WHERE tenant_id = $1 AND cloud_id = $2 AND cluster_id = $3 AND workload_id = $4`,
      [event.tenantId, event.cloudId, event.clusterId, event.workloadId],
    );

    const previousRow = previous.rows[0] as
      | { last_health_version: string; last_state: HealthState; last_notified_at: Date | null; flap_count: number }
      | undefined;

    if (previousRow && Number(previousRow.last_health_version) >= event.version) return;

    const shouldNotify = previousRow
      ? isMeaningfulTransition(previousRow.last_state, event.state) && outsideCooldown(previousRow.last_notified_at)
      : false;
    const flapCount = previousRow && previousRow.last_state !== event.state ? previousRow.flap_count + 1 : previousRow?.flap_count ?? 0;

    await pool.query(
      `
        INSERT INTO notification_state (
          tenant_id, cloud_id, cluster_id, workload_id, last_health_version, last_state, last_notified_at, flap_count, updated_at
        ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, now())
        ON CONFLICT (tenant_id, cloud_id, cluster_id, workload_id) DO UPDATE SET
          last_health_version = EXCLUDED.last_health_version,
          last_state = EXCLUDED.last_state,
          last_notified_at = COALESCE(EXCLUDED.last_notified_at, notification_state.last_notified_at),
          flap_count = EXCLUDED.flap_count,
          updated_at = now()
      `,
      [
        event.tenantId,
        event.cloudId,
        event.clusterId,
        event.workloadId,
        event.version,
        event.state,
        shouldNotify ? new Date().toISOString() : null,
        flapCount,
      ],
    );

    if (!previousRow || !shouldNotify || flapCount > 8) return;

    const job = notificationJobSchema.parse({
      jobId: `${workloadKey(event)}:${event.version}:fake:dashboard-log`,
      tenantId: event.tenantId,
      cloudId: event.cloudId,
      clusterId: event.clusterId,
      workloadId: event.workloadId,
      healthVersion: event.version,
      transition: { from: previousRow.last_state, to: event.state },
      reason: event.reason,
      destination: { type: "fake", target: "dashboard-log" },
      createdAt: new Date().toISOString(),
      attempt: 0,
    });

    await producer.send({ topic: topics.notificationJobs, messages: [{ key: job.jobId, value: JSON.stringify(job) }] });
    console.log("notification job", job.jobId);
  },
});

console.log(`notification policy consuming ${topics.health} as ${groupId}`);

function isMeaningfulTransition(from: HealthState, to: HealthState) {
  if (from === to) return false;
  if (from === "healthy" && to === "degraded") return true;
  if ((from === "healthy" || from === "degraded") && to === "down") return true;
  if (to === "stale" && from !== "initializing") return true;
  if ((from === "degraded" || from === "down" || from === "stale") && to === "healthy") return true;
  return false;
}

function outsideCooldown(lastNotifiedAt: Date | null) {
  return !lastNotifiedAt || Date.now() - lastNotifiedAt.getTime() > cooldownMs;
}

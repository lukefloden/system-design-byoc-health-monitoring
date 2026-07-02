import { workloadKey, type RawHealthObservation } from "@byoc/contracts";

const gatewayUrl = process.env.GATEWAY_URL ?? "http://localhost:3001";
const tenantKeys = parseTenantKeys(process.env.TENANT_API_KEYS ?? "tenant-a:dev-key-a,tenant-b:dev-key-b,noisy:dev-key-noisy");
const tenantCount = Number(process.env.SIM_TENANTS ?? 2);
const clusterCount = Number(process.env.SIM_CLUSTERS ?? 1);
const workloadCount = Number(process.env.SIM_WORKLOADS ?? 3);
const intervalMs = Number(process.env.SIM_HEARTBEAT_MS ?? 2_000);
const sequences = new Map<string, number>();

console.log(`simulator sending ${tenantCount * clusterCount * workloadCount} workloads every ${intervalMs}ms`);
setInterval(sendHeartbeatBatch, intervalMs);
await sendHeartbeatBatch();

async function sendHeartbeatBatch() {
  const observations: RawHealthObservation[] = [];
  for (let tenant = 0; tenant < tenantCount; tenant += 1) {
    const tenantId = tenant === 0 ? "tenant-a" : "tenant-b";
    for (let cluster = 1; cluster <= clusterCount; cluster += 1) {
      for (let workload = 1; workload <= workloadCount; workload += 1) {
        observations.push(createObservation({ tenantId, clusterId: `cluster-${cluster}`, workloadId: `service-${workload}` }));
      }
    }
  }

  await Promise.all(observations.map((observation) => sendObservation(observation.tenantId, observation)));
}

function createObservation(base: Pick<RawHealthObservation, "tenantId" | "clusterId" | "workloadId">): RawHealthObservation {
  const now = new Date().toISOString();
  const key = workloadKey(base);
  const sequence = (sequences.get(key) ?? 0) + 1;
  sequences.set(key, sequence);
  return {
    eventId: crypto.randomUUID(),
    ...base,
    sequence,
    observedAt: now,
    sentAt: now,
    desiredReplicas: 3,
    readyReplicas: 3,
    unavailableReplicas: 0,
    restartCount: 0,
    probeStatus: "passing",
    errorRate: 0,
    p95LatencyMs: 120,
  };
}

async function sendObservation(tenantId: string, observation: RawHealthObservation) {
  const apiKey = tenantKeys.get(tenantId);
  if (!apiKey) throw new Error(`No API key configured for ${tenantId}`);
  const response = await fetch(`${gatewayUrl}/observations`, {
    method: "POST",
    headers: { "content-type": "application/json", "x-api-key": apiKey },
    body: JSON.stringify(observation),
  });
  if (!response.ok) console.error("gateway rejected simulator observation", response.status, await response.text());
}

function parseTenantKeys(raw: string) {
  return new Map(
    raw
      .split(",")
      .map((entry) => entry.trim())
      .filter(Boolean)
      .map((entry) => {
        const [tenantId, key] = entry.split(":");
        return [tenantId, key] as const;
      }),
  );
}

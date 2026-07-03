import { workloadKey, type RawHealthObservation } from "@byoc/contracts";
import { listFleet, migrate } from "@byoc/database";
import { Hono } from "hono";

await migrate();

const gatewayUrl = process.env.GATEWAY_URL ?? "http://localhost:3001";
const tenantKeys = parseTenantKeys(process.env.TENANT_API_KEYS ?? "tenant-a:dev-key-a,tenant-b:dev-key-b,noisy:dev-key-noisy");
const tenantCount = Number(process.env.SIM_TENANTS ?? 2);
const cloudIds = (process.env.SIM_CLOUDS ?? "aws,gcp,azure").split(",").map((cloud) => cloud.trim()).filter(Boolean);
const clusterCount = Number(process.env.SIM_CLUSTERS ?? 2);
const intervalMs = Number(process.env.SIM_HEARTBEAT_MS ?? 2_000);
const sequencesPath = new URL("../sequences.json", import.meta.url);
const sequences = await loadSequences();
const startedAt = Date.now();
let enabled = process.env.SIMULATOR_ENABLED === "true";
const workloadProfiles = ["api", "checkout", "billing", "worker", "search"] as const;
type WorkloadProfile = (typeof workloadProfiles)[number];

const app = new Hono();
app.get("/healthz", (c) => c.json({ ok: true }));
app.get("/control", (c) => c.json(simulatorStatus()));
app.post("/control", async (c) => {
  const body = (await c.req.json().catch(() => ({}))) as { enabled?: boolean };
  enabled = body.enabled === true;
  if (enabled) void sendHeartbeatBatch().catch((error) => console.error("simulator heartbeat failed", error));
  return c.json(simulatorStatus());
});

const simulatorPort = Number(process.env.SIMULATOR_PORT ?? 3002);
Bun.serve({ fetch: app.fetch, port: simulatorPort });

console.log(`customer-cloud agent simulator watching ${tenantCount * cloudIds.length * clusterCount * workloadProfiles.length} workloads every ${intervalMs}ms`);
console.log(`simulator seeded ${sequences.size} workload sequence counters from disk and database`);
console.log(`simulator control listening on http://localhost:${simulatorPort}; enabled=${enabled}`);
setInterval(() => {
  if (enabled) void sendHeartbeatBatch().catch((error) => console.error("simulator heartbeat failed", error));
}, intervalMs);

async function sendHeartbeatBatch() {
  const observations: RawHealthObservation[] = [];
  for (let tenant = 0; tenant < tenantCount; tenant += 1) {
    const tenantId = tenant === 0 ? "tenant-a" : "tenant-b";
    for (const cloudId of cloudIds) {
      for (let cluster = 1; cluster <= clusterCount; cluster += 1) {
        for (const workloadId of workloadProfiles) {
          const observation = createObservation({ tenantId, cloudId, clusterId: `${cloudId}-cluster-${cluster}`, workloadId });
          if (observation) observations.push(observation);
        }
      }
    }
  }

  await Promise.all(observations.map((observation) => sendObservation(observation.tenantId, observation)));
  await Bun.write(sequencesPath, JSON.stringify(Object.fromEntries(sequences), null, 2));
}

function createObservation(base: Pick<RawHealthObservation, "tenantId" | "cloudId" | "clusterId" | "workloadId">): RawHealthObservation | undefined {
  const now = new Date().toISOString();
  const key = workloadKey(base);
  const sequence = (sequences.get(key) ?? 0) + 1;
  const signals = signalsFor(base.workloadId as WorkloadProfile, sequence);
  if (!signals) return undefined;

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
    ...signals,
  };
}

function signalsFor(profile: WorkloadProfile, sequence: number): Partial<RawHealthObservation> | undefined {
  const elapsedSeconds = Math.floor((Date.now() - startedAt) / 1_000);

  if (profile === "api") {
    return { readyReplicas: 3, unavailableReplicas: 0, probeStatus: "passing", errorRate: 0.001, p95LatencyMs: 140 };
  }

  if (profile === "checkout") {
    return { readyReplicas: 2, unavailableReplicas: 1, probeStatus: "passing", errorRate: 0.01, p95LatencyMs: 450 };
  }

  if (profile === "billing") {
    const phase = elapsedSeconds % 36;
    if (phase < 12) return { readyReplicas: 0, unavailableReplicas: 3, probeStatus: "failing", errorRate: 0.8, p95LatencyMs: 4_000 };
    if (phase < 24) return { readyReplicas: 1, unavailableReplicas: 2, probeStatus: "passing", errorRate: 0.04, p95LatencyMs: 1_400 };
    return { readyReplicas: 3, unavailableReplicas: 0, probeStatus: "passing", errorRate: 0.001, p95LatencyMs: 180 };
  }

  if (profile === "worker") {
    const phase = elapsedSeconds % 32;
    if (phase >= 12 && phase < 22) return undefined;
    return { readyReplicas: 3, unavailableReplicas: 0, probeStatus: "passing", errorRate: 0.002, p95LatencyMs: 220 };
  }

  if (profile === "search") {
    if (sequence % 5 === 0) return { readyReplicas: 0, unavailableReplicas: 3, probeStatus: "failing", errorRate: 0.45, p95LatencyMs: 2_500, restartCount: sequence };
    if (sequence % 2 === 0) return { readyReplicas: 2, unavailableReplicas: 1, probeStatus: "passing", errorRate: 0.03, p95LatencyMs: 1_100, restartCount: sequence };
    return { readyReplicas: 3, unavailableReplicas: 0, probeStatus: "passing", errorRate: 0.001, p95LatencyMs: 160, restartCount: sequence };
  }
}

async function sendObservation(tenantId: string, observation: RawHealthObservation) {
  const apiKey = tenantKeys.get(tenantId);
  if (!apiKey) throw new Error(`No API key configured for ${tenantId}`);
  try {
    const response = await fetch(`${gatewayUrl}/observations`, {
      method: "POST",
      headers: { "content-type": "application/json", "x-api-key": apiKey },
      body: JSON.stringify(observation),
    });
    if (!response.ok) console.error("gateway rejected simulator observation", response.status, await response.text());
  } catch (error) {
    console.error(`gateway unavailable for ${workloadKey(observation)}`, error instanceof Error ? error.message : error);
  }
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

function simulatorStatus() {
  return {
    enabled,
    watchedWorkloads: tenantCount * cloudIds.length * clusterCount * workloadProfiles.length,
    heartbeatMs: intervalMs,
    cloudIds,
    clusterCount,
    tenantCount,
  };
}

async function loadSequences() {
  const sequences = new Map<string, number>(Object.entries(await Bun.file(sequencesPath).json().catch(() => ({}))));
  const tenantIds = Array.from({ length: tenantCount }, (_, index) => (index === 0 ? "tenant-a" : "tenant-b"));
  for (const tenantId of tenantIds) {
    try {
      const workloads = await listFleet(tenantId);
      for (const workload of workloads) {
        const key = workloadKey(workload);
        sequences.set(key, Math.max(sequences.get(key) ?? 0, workload.sequence));
      }
    } catch (error) {
      console.warn(`simulator could not seed sequences for ${tenantId}`, error instanceof Error ? error.message : error);
    }
  }
  return sequences;
}

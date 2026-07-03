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
const jitterMs = Number(process.env.SIM_JITTER_MS ?? 250);
const scenarioCycleS = Number(process.env.SIM_SCENARIO_CYCLE_S ?? 180);
const sequences = await seedSequencesFromDatabase();
const startedAt = Date.now();
let enabled = process.env.SIMULATOR_ENABLED === "true";
const heartbeatTimers: ReturnType<typeof setInterval>[] = [];
const workloadProfiles = ["api", "checkout", "billing", "worker", "search"] as const;
type WorkloadProfile = (typeof workloadProfiles)[number];

const app = new Hono();
app.get("/healthz", (c) => c.json({ ok: true }));
app.get("/control", (c) => c.json(simulatorStatus()));
app.post("/control", async (c) => {
  const body = (await c.req.json().catch(() => ({}))) as { enabled?: boolean };
  enabled = body.enabled === true;
  return c.json(simulatorStatus());
});

const simulatorPort = Number(process.env.SIMULATOR_PORT ?? 3002);
Bun.serve({ fetch: app.fetch, port: simulatorPort });

console.log(`customer-cloud agent simulator watching ${tenantCount * cloudIds.length * clusterCount * workloadProfiles.length} workloads every ${intervalMs}ms (staggered up to ${intervalMs}ms, jitter ±${jitterMs}ms)`);
console.log(`simulator seeded ${sequences.size} workload sequence counters from database`);
console.log(`simulator control listening on http://localhost:${simulatorPort}; enabled=${enabled}`);
scheduleAllWorkloads();

function scheduleAllWorkloads() {
  for (let tenant = 0; tenant < tenantCount; tenant += 1) {
    const tenantId = tenant === 0 ? "tenant-a" : "tenant-b";
    for (const cloudId of cloudIds) {
      for (let cluster = 1; cluster <= clusterCount; cluster += 1) {
        for (const workloadId of workloadProfiles) {
          const base = { tenantId, cloudId, clusterId: `${cloudId}-cluster-${cluster}`, workloadId };
          const staggerMs = stableStaggerMs(workloadKey(base), intervalMs);
          setTimeout(() => {
            const send = () => {
              if (!enabled) return;
              const observation = createObservation(base);
              if (observation) void sendObservation(tenantId, observation).catch((error) => console.error("simulator heartbeat failed", error));
            };
            send();
            heartbeatTimers.push(setInterval(send, nextHeartbeatDelayMs(workloadKey(base))));
          }, staggerMs);
        }
      }
    }
  }
}

function createObservation(base: Pick<RawHealthObservation, "tenantId" | "cloudId" | "clusterId" | "workloadId">): RawHealthObservation | undefined {
  const key = workloadKey(base);
  const sentMs = Date.now();
  const observedMs = sentMs - observationLagMs(key);
  const sequence = (sequences.get(key) ?? 0) + 1;
  const signals = signalsFor(base, sequence);
  if (!signals) return undefined;

  sequences.set(key, sequence);
  return {
    eventId: crypto.randomUUID(),
    ...base,
    sequence,
    observedAt: new Date(observedMs).toISOString(),
    sentAt: new Date(sentMs).toISOString(),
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

function signalsFor(
  base: Pick<RawHealthObservation, "tenantId" | "cloudId" | "clusterId" | "workloadId">,
  sequence: number,
): Partial<RawHealthObservation> | undefined {
  const profile = base.workloadId as WorkloadProfile;
  const key = workloadKey(base);
  const elapsedSeconds = Math.floor((Date.now() - startedAt) / 1_000);
  const healthy = { readyReplicas: 3, unavailableReplicas: 0, probeStatus: "passing" as const, errorRate: 0.001, p95LatencyMs: 160 };

  if (profile === "api") {
    return { ...healthy, p95LatencyMs: 140 };
  }

  if (profile === "checkout") {
    return { readyReplicas: 2, unavailableReplicas: 1, probeStatus: "passing", errorRate: 0.01, p95LatencyMs: 450 };
  }

  if (profile === "billing") {
    const phase = scenarioPhase(elapsedSeconds, key, scenarioCycleS);
    if (phase < scenarioCycleS / 3) {
      return { readyReplicas: 0, unavailableReplicas: 3, probeStatus: "failing", errorRate: 0.8, p95LatencyMs: 4_000 };
    }
    if (phase < (scenarioCycleS * 2) / 3) {
      return { readyReplicas: 1, unavailableReplicas: 2, probeStatus: "passing", errorRate: 0.04, p95LatencyMs: 1_400 };
    }
    return { ...healthy, p95LatencyMs: 180 };
  }

  if (profile === "worker") {
    if (stableStaggerMs(`${key}:pause`, 4) !== 0) return { ...healthy, p95LatencyMs: 220 };
    const pauseCycleS = Math.max(90, Math.floor(scenarioCycleS * 0.75));
    const phase = scenarioPhase(elapsedSeconds, key, pauseCycleS);
    if (phase >= pauseCycleS * 0.4 && phase < pauseCycleS * 0.5) return undefined;
    return { ...healthy, p95LatencyMs: 220 };
  }

  if (profile === "search") {
    if (stableStaggerMs(key, 5) !== 0) return { ...healthy, restartCount: sequence };
    const incidentCycleS = Math.max(240, scenarioCycleS * 2);
    const phase = scenarioPhase(elapsedSeconds, key, incidentCycleS);
    if (phase < incidentCycleS * 0.15) {
      return { readyReplicas: 2, unavailableReplicas: 1, probeStatus: "passing", errorRate: 0.03, p95LatencyMs: 1_100, restartCount: sequence };
    }
    if (phase < incidentCycleS * 0.2) {
      return { readyReplicas: 0, unavailableReplicas: 3, probeStatus: "failing", errorRate: 0.45, p95LatencyMs: 2_500, restartCount: sequence };
    }
    return { ...healthy, restartCount: sequence };
  }
}

function scenarioPhase(elapsedSeconds: number, key: string, cycleS: number) {
  return (elapsedSeconds + phaseOffsetS(key, cycleS)) % cycleS;
}

function phaseOffsetS(key: string, cycleS: number) {
  return stableStaggerMs(key, cycleS);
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

function stableStaggerMs(key: string, windowMs: number) {
  let hash = 0;
  for (let index = 0; index < key.length; index += 1) {
    hash = (hash * 31 + key.charCodeAt(index)) >>> 0;
  }
  return hash % windowMs;
}

function observationLagMs(key: string) {
  return 15 + (stableStaggerMs(`${key}:lag`, 120));
}

function nextHeartbeatDelayMs(key: string) {
  if (jitterMs <= 0) return intervalMs;
  const spread = stableStaggerMs(`${key}:jitter`, jitterMs * 2 + 1);
  return intervalMs + spread - jitterMs;
}

function simulatorStatus() {
  return {
    enabled,
    watchedWorkloads: tenantCount * cloudIds.length * clusterCount * workloadProfiles.length,
    heartbeatMs: intervalMs,
    jitterMs,
    scenarioCycleS,
    cloudIds,
    clusterCount,
    tenantCount,
  };
}

async function seedSequencesFromDatabase() {
  const sequences = new Map<string, number>();
  const tenantIds = Array.from({ length: tenantCount }, (_, index) => (index === 0 ? "tenant-a" : "tenant-b"));
  for (const tenantId of tenantIds) {
    try {
      const workloads = await listFleet(tenantId);
      for (const workload of workloads) {
        const key = workloadKey(workload);
        sequences.set(key, workload.sequence);
      }
    } catch (error) {
      console.warn(`simulator could not seed sequences for ${tenantId}`, error instanceof Error ? error.message : error);
    }
  }
  return sequences;
}

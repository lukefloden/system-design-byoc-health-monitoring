import { rawHealthObservationSchema, workloadKey, type RawHealthObservation } from "@byoc/contracts";
import { createProducer, topics } from "@byoc/kafka";
import { Hono } from "hono";

const app = new Hono();
const producer = await createProducer("gateway");
const apiKeys = parseApiKeys(process.env.TENANT_API_KEYS ?? "tenant-a:dev-key-a,tenant-b:dev-key-b,noisy:dev-key-noisy");
const maxInflight = Number(process.env.GATEWAY_MAX_INFLIGHT ?? 100);
const maxRps = Number(process.env.GATEWAY_MAX_RPS ?? 200);
const requestWindows = new Map<string, { count: number; resetAt: number; inflight: number }>();

app.get("/healthz", (c) => c.json({ ok: true }));
app.get("/readyz", (c) => c.json({ ok: true }));

app.post("/observations", async (c) => {
  const apiKey = c.req.header("x-api-key");
  const tenantId = apiKey ? apiKeys.get(apiKey) : undefined;
  if (!tenantId) return c.json({ error: "invalid api key" }, 401);

  const quota = enterTenantQuota(tenantId);
  if (!quota.allowed) return c.json({ error: quota.reason }, 429);

  try {
    const rawBody = await c.req.text();
    if (rawBody.length > 128_000) return c.json({ error: "payload too large" }, 413);

    const parsed = JSON.parse(rawBody) as unknown;
    const items = Array.isArray(parsed) ? parsed : [parsed];
    if (items.length > 100) return c.json({ error: "batch too large" }, 413);

    const receivedAt = new Date().toISOString();
    const observations = items.map((item) => rawHealthObservationSchema.parse(item));
    const wrongTenant = observations.find((item) => item.tenantId !== tenantId);
    if (wrongTenant) return c.json({ error: "tenant mismatch" }, 403);

    await producer.send({
      topic: topics.raw,
      messages: observations.map((observation) => ({
        key: workloadKey(observation),
        value: JSON.stringify({ ...observation, receivedAt, schemaVersion: 1 }),
        headers: { tenantId },
      })),
    });

    return c.json({ accepted: observations.length, receivedAt });
  } catch (error) {
    return c.json({ error: error instanceof Error ? error.message : "invalid request" }, 400);
  } finally {
    leaveTenantQuota(tenantId);
  }
});

const port = Number(process.env.PORT ?? process.env.GATEWAY_PORT ?? 3001);
Bun.serve({ fetch: app.fetch, port });
console.log(`gateway listening on http://localhost:${port}`);

function parseApiKeys(raw: string) {
  const entries = raw
    .split(",")
    .map((entry) => entry.trim())
    .filter(Boolean)
    .map((entry) => {
      const [tenantId, key] = entry.split(":");
      return [key, tenantId] as const;
    });
  return new Map(entries);
}

function enterTenantQuota(tenantId: string): { allowed: true } | { allowed: false; reason: string } {
  const now = Date.now();
  const current = requestWindows.get(tenantId) ?? { count: 0, resetAt: now + 1_000, inflight: 0 };
  if (current.resetAt <= now) {
    current.count = 0;
    current.resetAt = now + 1_000;
  }
  if (current.inflight >= maxInflight) return { allowed: false, reason: "tenant concurrency limit exceeded" };
  if (current.count >= maxRps) return { allowed: false, reason: "tenant request rate exceeded" };
  current.count += 1;
  current.inflight += 1;
  requestWindows.set(tenantId, current);
  return { allowed: true };
}

function leaveTenantQuota(tenantId: string) {
  const current = requestWindows.get(tenantId);
  if (current) current.inflight = Math.max(0, current.inflight - 1);
}

export function createObservation(overrides: Partial<RawHealthObservation> = {}): RawHealthObservation {
  const now = new Date().toISOString();
  return {
    eventId: crypto.randomUUID(),
    tenantId: "tenant-a",
    cloudId: "aws",
    clusterId: "aws-cluster-1",
    workloadId: "checkout",
    sequence: 1,
    observedAt: now,
    sentAt: now,
    desiredReplicas: 3,
    readyReplicas: 3,
    unavailableReplicas: 0,
    restartCount: 0,
    probeStatus: "passing",
    errorRate: 0,
    p95LatencyMs: 120,
    ...overrides,
  };
}

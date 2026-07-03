import { notificationDispatchedSchema, notificationJobSchema, rawHealthObservationSchema, workloadHealthEvaluatedSchema, workloadKey, type RawHealthObservation } from "@byoc/contracts";
import { countDeliveries, listDeliveries, listDeliveriesSince, listFleet, migrate } from "@byoc/database";
import { createConsumer, parseMessage, topics } from "@byoc/kafka";
import { Hono } from "hono";

await migrate();

const app = new Hono();
const subscribers = new Map<string, Set<ReadableStreamDefaultController<Uint8Array>>>();
const encoder = new TextEncoder();
const sequenceByWorkload = new Map<string, number>();
for (const tenantId of ["tenant-a", "tenant-b", "noisy"]) {
  try {
    const workloads = await listFleet(tenantId);
    for (const workload of workloads) {
      sequenceByWorkload.set(workloadKey(workload), workload.sequence);
    }
  } catch { /* tenant may not have data yet */ }
}
const gatewayUrl = process.env.GATEWAY_URL ?? "http://localhost:3001";
const simulatorUrl = process.env.SIMULATOR_URL ?? "http://localhost:3002";
const tenantKeys = parseTenantKeys(process.env.TENANT_API_KEYS ?? "tenant-a:dev-key-a,tenant-b:dev-key-b,noisy:dev-key-noisy");
const seenDeliveries = new Set<string>();
const jobCache = new Map<string, ReturnType<typeof notificationJobSchema.parse>>();
const serverStartedAt = new Date().toISOString();
for (const tenantId of ["tenant-a", "tenant-b", "noisy"]) {
  try {
    const deliveries = await listDeliveries(tenantId);
    for (const delivery of deliveries) seenDeliveries.add(delivery.jobId);
  } catch { /* tenant may not have data yet */ }
}

app.get("/healthz", (c) => c.json({ ok: true }));
app.get("/readyz", (c) => c.json({ ok: true }));
app.get("/", (c) => c.html(dashboardHtml));

app.get("/api/fleet", async (c) => {
  const tenantId = c.req.query("tenantId") ?? "tenant-a";
  const workloads = await listFleet(tenantId);
  return c.json({ tenantId, serverTime: new Date().toISOString(), workloads });
});

app.get("/api/notifications", async (c) => {
  const tenantId = c.req.query("tenantId") ?? "tenant-a";
  const [deliveries, total] = await Promise.all([listDeliveries(tenantId), countDeliveries(tenantId)]);
  return c.json({ tenantId, serverTime: new Date().toISOString(), total, deliveries });
});

app.post("/api/internal/notification-dispatched", async (c) => {
  const dispatch = notificationDispatchedSchema.parse(await c.req.json());
  publishDispatch(dispatch);
  return c.json({ ok: true });
});

app.get("/api/simulator/control", async (c) => {
  try {
    const response = await fetch(`${simulatorUrl}/control`);
    const status = (await response.json()) as Record<string, unknown>;
    return c.json(status, response.ok ? 200 : 502);
  } catch (error) {
    return c.json({ enabled: false, unavailable: true, error: error instanceof Error ? error.message : "simulator unavailable" }, 503);
  }
});

app.post("/api/simulator/control", async (c) => {
  try {
    const body = (await c.req.json().catch(() => ({}))) as { enabled?: boolean };
    const response = await fetch(`${simulatorUrl}/control`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ enabled: body.enabled === true }),
    });
    const status = (await response.json()) as Record<string, unknown>;
    return c.json(status, response.ok ? 200 : 502);
  } catch (error) {
    return c.json({ enabled: false, unavailable: true, error: error instanceof Error ? error.message : "simulator unavailable" }, 503);
  }
});

app.get("/api/fleet/events", (c) => {
  const tenantId = c.req.query("tenantId") ?? "tenant-a";
  const stream = new ReadableStream<Uint8Array>({
    start(controller) {
      addSubscriber(tenantId, controller);
      controller.enqueue(encoder.encode(`event: connected\ndata: ${JSON.stringify({ tenantId, at: new Date().toISOString() })}\n\n`));
      const heartbeat = setInterval(() => {
        controller.enqueue(encoder.encode(`event: heartbeat\ndata: ${JSON.stringify({ at: new Date().toISOString() })}\n\n`));
      }, 15_000);

      c.req.raw.signal.addEventListener("abort", () => {
        clearInterval(heartbeat);
        removeSubscriber(tenantId, controller);
      });
    },
  });

  return new Response(stream, {
    headers: {
      "Cache-Control": "no-cache",
      Connection: "keep-alive",
      "Content-Type": "text/event-stream",
    },
  });
});

app.post("/api/simulator/scenarios/:scenario", async (c) => {
  const scenario = c.req.param("scenario");
  const body = (await c.req.json().catch(() => ({}))) as { tenantId?: string; cloudId?: string; clusterId?: string; workloadId?: string };
  const tenantId = body.tenantId ?? "tenant-a";
  const cloudId = body.cloudId ?? "aws";
  const clusterId = body.clusterId ?? `${cloudId}-cluster-1`;
  const workloadId = body.workloadId ?? "manual-demo";

  if (scenario === "stale") {
    return c.json({ scenario, message: "heartbeat paused; stale worker will mark existing workload stale after the threshold" });
  }

  if (scenario === "noisy") {
    const requests = Array.from({ length: 80 }, (_, index) =>
      sendObservation(tenantId, createObservation({ tenantId, cloudId: "aws", clusterId: `aws-cluster-${(index % 3) + 1}`, workloadId: `batch-${index % 12}` })),
    );
    const results = await Promise.allSettled(requests);
    return c.json({ scenario, tenantId, sent: results.filter((result) => result.status === "fulfilled").length, attempted: results.length });
  }

  if (scenario === "multi-cloud") {
    const clouds = ["aws", "gcp", "azure"];
    const workloads = ["checkout", "api", "billing", "worker"];
    const observations = clouds.flatMap((nextCloud) =>
      [1, 2].flatMap((cluster) =>
        workloads.map((nextWorkload, index) =>
          createObservation({
            tenantId,
            cloudId: nextCloud,
            clusterId: `${nextCloud}-cluster-${cluster}`,
            workloadId: nextWorkload,
            ...(index === 1 && cluster === 2 ? signalsForScenario("degraded") : {}),
          }),
        ),
      ),
    );
    await Promise.all(observations.map((observation) => sendObservation(tenantId, observation)));
    return c.json({ scenario, observations: observations.length });
  }

  const current = (await listFleet(tenantId)).find(
    (item) => item.cloudId === cloudId && item.clusterId === clusterId && item.workloadId === workloadId,
  );
  const observation = createObservation({
    tenantId,
    cloudId,
    clusterId,
    workloadId,
    sequence: current ? current.sequence + 1 : undefined,
    ...signalsForScenario(scenario),
  });
  await sendObservation(tenantId, observation);
  return c.json({ scenario, observation });
});

const consumer = await createConsumer("web-realtime", process.env.REALTIME_GROUP_ID ?? "web-realtime", topics.health, {
  fromBeginning: false,
});
await consumer.run({
  eachMessage: async (payload) => {
    const event = workloadHealthEvaluatedSchema.parse(parseMessage(payload));
    publish(event.tenantId, "workload", event);
  },
});

const notificationConsumer = await createConsumer(
  "web-notifications",
  process.env.NOTIFICATION_REALTIME_GROUP_ID ?? "web-notifications",
  topics.notificationJobs,
  { fromBeginning: false },
);

await notificationConsumer.run({
  eachMessage: async (payload) => {
    const job = notificationJobSchema.parse(parseMessage(payload));
    jobCache.set(job.jobId, job);
    if (jobCache.size > 300) {
      const oldest = jobCache.keys().next().value;
      if (oldest) jobCache.delete(oldest);
    }
    publish(job.tenantId, "notification-queued", {
      at: new Date().toISOString(),
      topic: topics.notificationJobs,
      job,
    });
  },
});

setInterval(async () => {
  for (const tenantId of ["tenant-a", "tenant-b", "noisy"]) {
    try {
      const deliveries = await listDeliveriesSince(tenantId, serverStartedAt);
      for (const delivery of deliveries) {
        if (seenDeliveries.has(delivery.jobId)) continue;
        try {
          const cachedJob = jobCache.get(delivery.jobId);
          if (cachedJob) {
            publishDispatch(
              notificationDispatchedSchema.parse({
                ...cachedJob,
                deliveredAt: delivery.deliveredAt,
                status: delivery.status as "delivered" | "failed",
              }),
            );
            continue;
          }
          if (delivery.transition) {
            publishDispatch(
              notificationDispatchedSchema.parse({
                jobId: delivery.jobId,
                tenantId: delivery.tenantId,
                cloudId: delivery.cloudId,
                clusterId: delivery.clusterId,
                workloadId: delivery.workloadId,
                healthVersion: delivery.healthVersion,
                transition: delivery.transition,
                reason: delivery.reason,
                destination: delivery.destination,
                createdAt: delivery.deliveredAt,
                attempt: delivery.attempt,
                deliveredAt: delivery.deliveredAt,
                status: delivery.status as "delivered" | "failed",
              }),
            );
            continue;
          }
          publishDispatchFromDelivery(delivery);
        } catch (error) {
          console.warn("delivery poll skipped", delivery.jobId, error instanceof Error ? error.message : error);
        }
      }
    } catch (error) {
      console.warn("delivery poll failed", tenantId, error instanceof Error ? error.message : error);
    }
  }
}, 1_000);

const port = Number(process.env.PORT ?? process.env.WEB_PORT ?? 3000);
Bun.serve({ fetch: app.fetch, port });
console.log(`web listening on http://localhost:${port}`);

function addSubscriber(tenantId: string, controller: ReadableStreamDefaultController<Uint8Array>) {
  const existing = subscribers.get(tenantId) ?? new Set();
  existing.add(controller);
  subscribers.set(tenantId, existing);
}

function removeSubscriber(tenantId: string, controller: ReadableStreamDefaultController<Uint8Array>) {
  subscribers.get(tenantId)?.delete(controller);
}

function publish(tenantId: string, event: string, data: unknown) {
  const payload = encoder.encode(`event: ${event}\ndata: ${JSON.stringify(data)}\n\n`);
  for (const subscriber of subscribers.get(tenantId) ?? []) {
    try {
      subscriber.enqueue(payload);
    } catch {
      subscribers.get(tenantId)?.delete(subscriber);
    }
  }
}

function publishDispatch(dispatch: ReturnType<typeof notificationDispatchedSchema.parse>) {
  if (seenDeliveries.has(dispatch.jobId)) return;
  seenDeliveries.add(dispatch.jobId);
  publish(dispatch.tenantId, "notification-dispatched", dispatch);
}

function publishDispatchFromDelivery(delivery: Awaited<ReturnType<typeof listDeliveriesSince>>[number]) {
  if (seenDeliveries.has(delivery.jobId)) return;
  seenDeliveries.add(delivery.jobId);
  publish(delivery.tenantId, "notification-dispatched", {
    jobId: delivery.jobId,
    tenantId: delivery.tenantId,
    cloudId: delivery.cloudId,
    clusterId: delivery.clusterId,
    workloadId: delivery.workloadId,
    healthVersion: delivery.healthVersion,
    transition: delivery.transition,
    reason: delivery.reason,
    destination: delivery.destination,
    deliveredAt: delivery.deliveredAt,
    status: delivery.status,
  });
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

async function sendObservation(tenantId: string, observation: RawHealthObservation) {
  const apiKey = tenantKeys.get(tenantId);
  if (!apiKey) throw new Error(`No API key configured for ${tenantId}`);

  const response = await fetch(`${gatewayUrl}/observations`, {
    method: "POST",
    headers: { "content-type": "application/json", "x-api-key": apiKey },
    body: JSON.stringify(rawHealthObservationSchema.parse(observation)),
  });

  if (!response.ok) throw new Error(`Gateway rejected observation: ${response.status} ${await response.text()}`);
}

function createObservation(overrides: Partial<RawHealthObservation> = {}): RawHealthObservation {
  const now = new Date().toISOString();
  const base = {
    tenantId: overrides.tenantId ?? "tenant-a",
    cloudId: overrides.cloudId ?? "aws",
    clusterId: overrides.clusterId ?? `${overrides.cloudId ?? "aws"}-cluster-1`,
    workloadId: overrides.workloadId ?? "checkout",
  };
  const key = workloadKey(base);
  const sequence = Math.max(overrides.sequence ?? 0, (sequenceByWorkload.get(key) ?? 0) + 1);
  sequenceByWorkload.set(key, sequence);

  return {
    eventId: crypto.randomUUID(),
    ...base,
    desiredReplicas: 3,
    readyReplicas: 3,
    unavailableReplicas: 0,
    restartCount: 0,
    probeStatus: "passing",
    errorRate: 0,
    p95LatencyMs: 120,
    ...overrides,
    sequence,
    observedAt: overrides.observedAt ?? now,
    sentAt: overrides.sentAt ?? now,
  };
}

function signalsForScenario(scenario: string): Partial<RawHealthObservation> {
  if (scenario === "degraded") return { readyReplicas: 2, unavailableReplicas: 1 };
  if (scenario === "down") return { readyReplicas: 0, unavailableReplicas: 3, probeStatus: "failing", errorRate: 0.8 };
  if (scenario === "recovery" || scenario === "healthy") return { readyReplicas: 3, unavailableReplicas: 0, probeStatus: "passing", errorRate: 0 };
  if (scenario === "latency") return { p95LatencyMs: 1_250 };
  return {};
}

const staleThresholdMs = Number(process.env.STALE_THRESHOLD_MS ?? 4500);

const dashboardHtml = String.raw`<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>BYOC Fleet Health</title>
  <style>
    :root { color-scheme: dark; font-family: "IBM Plex Mono", "Berkeley Mono", ui-monospace, SFMono-Regular, Menlo, monospace; background: #070806; color: #e6f1df; --line: #27311f; --panel: #0d120b; --panel2: #11190f; --green: #63ff8f; --amber: #ffcf5a; --red: #ff4d4d; --gray: #74806f; --violet: #b99cff; }
    * { box-sizing: border-box; }
    body { margin: 0; min-height: 100vh; background: linear-gradient(90deg, rgb(99 255 143 / 4%) 1px, transparent 1px), linear-gradient(rgb(99 255 143 / 3%) 1px, transparent 1px), radial-gradient(circle at 12% 0%, #1a351d 0, transparent 28rem), #070806; background-size: 44px 44px, 44px 44px, auto; }
    main { width: min(1600px, calc(100vw - 28px)); margin: 0 auto; padding: 22px 0; }
    header { display: grid; grid-template-columns: 1fr auto; gap: 18px; align-items: end; margin-bottom: 16px; }
    h1 { font-family: Georgia, "Times New Roman", serif; font-size: clamp(34px, 5vw, 78px); line-height: .86; letter-spacing: -.06em; margin: 0; color: #f6ffe9; text-shadow: 0 0 36px rgb(99 255 143 / 18%); }
    .eyebrow, .muted { color: #8a9a82; }
    .eyebrow { text-transform: uppercase; letter-spacing: .18em; font-size: 12px; margin: 0 0 10px; }
    .connection { border: 1px solid var(--line); background: #0a0f08; border-radius: 2px; padding: 10px 12px; font-size: 12px; text-transform: uppercase; min-width: 150px; text-align: center; box-shadow: inset 0 0 18px rgb(99 255 143 / 6%); }
    .panel { background: color-mix(in srgb, var(--panel) 92%, transparent); border: 1px solid var(--line); border-radius: 3px; box-shadow: 0 24px 90px rgb(0 0 0 / 45%), inset 0 1px 0 rgb(255 255 255 / 4%); }
    .toolbar { display: flex; flex-wrap: wrap; gap: 8px; padding: 10px; margin-bottom: 14px; align-items: center; }
    select, button { border: 1px solid #33402a; background: #0a0f08; color: #e6f1df; padding: 8px 10px; border-radius: 2px; font: inherit; font-size: 12px; }
    button { cursor: pointer; text-transform: uppercase; letter-spacing: .08em; }
    button:hover { background: #142013; border-color: var(--green); color: var(--green); }
    .cta-bar { display: flex; justify-content: space-between; align-items: center; padding: 14px 18px; margin-bottom: 12px; border-left: 4px solid var(--amber); }
    .cta-bar.on { border-left-color: var(--green); }
    .cta-left { display: flex; flex-direction: column; gap: 2px; }
    .cta-left strong { font-size: 14px; letter-spacing: .04em; }
    .sim-toggle { font-size: 13px; padding: 10px 18px; border-width: 2px; font-weight: 800; }
    .sim-toggle.on { border-color: var(--green); color: var(--green); background: rgb(99 255 143 / 8%); box-shadow: inset 0 0 24px rgb(99 255 143 / 12%), 0 0 18px rgb(99 255 143 / 8%); }
    .sim-toggle.off { border-color: var(--amber); color: var(--amber); background: rgb(255 207 90 / 6%); }
    .seg-control { display: inline-flex; border: 1px solid #33402a; border-radius: 2px; overflow: hidden; background: #0a0f08; }
    .seg-option { border: 0; border-radius: 0; padding: 6px 12px; background: transparent; color: #8a9a82; font-size: 11px; font-weight: 700; letter-spacing: .1em; text-transform: uppercase; }
    .seg-option + .seg-option { border-left: 1px solid #33402a; }
    .seg-option:hover:not(.active):not(:disabled) { background: #142013; color: #dcebd4; }
    .seg-option.active { background: rgb(99 255 143 / 12%); color: var(--green); box-shadow: inset 0 0 18px rgb(99 255 143 / 10%); }
    .seg-option.active-warn { background: rgb(255 207 90 / 10%); color: var(--amber); box-shadow: inset 0 0 18px rgb(255 207 90 / 8%); }
    .seg-option:disabled { opacity: .45; cursor: not-allowed; }
    .summary { display: flex; flex-wrap: wrap; gap: 6px; margin-bottom: 10px; }
    .stat { flex: 1 1 0; min-width: 84px; padding: 6px 10px; border: 1px solid #2a3524; border-left-width: 2px; border-left-color: #3a4634; border-radius: 2px; background: #0a0f08; color: #8a9a82; transition: border-color .3s ease, color .3s ease, background .3s ease, box-shadow .3s ease; }
    .stat-label { display: block; font-size: 10px; text-transform: uppercase; letter-spacing: .1em; }
    .stat-value { display: block; font-size: 18px; line-height: 1; margin-top: 2px; color: #9aa892; font-weight: 700; transition: color .3s ease; }
    .stat.flash.healthy { border-left-color: var(--green); color: #b9e8c8; background: rgb(99 255 143 / 7%); box-shadow: inset 0 0 16px rgb(99 255 143 / 8%); }
    .stat.flash.healthy .stat-value { color: var(--green); }
    .stat.flash.degraded { border-left-color: var(--amber); color: #e8d4a8; background: rgb(255 207 90 / 7%); box-shadow: inset 0 0 16px rgb(255 207 90 / 8%); }
    .stat.flash.degraded .stat-value { color: var(--amber); }
    .stat.flash.down { border-left-color: var(--red); color: #e8b0b0; background: rgb(255 77 77 / 8%); box-shadow: inset 0 0 16px rgb(255 77 77 / 10%); }
    .stat.flash.down .stat-value { color: var(--red); }
    .stat.flash.stale { border-left-color: var(--gray); color: #c1ccb9; background: rgb(116 128 111 / 10%); }
    .stat.flash.stale .stat-value { color: #c1ccb9; }
    .stat.flash.initializing { border-left-color: var(--violet); color: #d4c4f5; background: rgb(185 156 255 / 8%); box-shadow: inset 0 0 16px rgb(185 156 255 / 8%); }
    .stat.flash.initializing .stat-value { color: var(--violet); }
    .workspace { display: grid; grid-template-columns: minmax(0, 1.75fr) minmax(360px, .75fr); gap: 14px; align-items: stretch; }
    .side-column { display: flex; flex-direction: column; gap: 14px; min-height: 0; }
    .event-panel, .center-panel { display: flex; flex-direction: column; min-height: 0; }
    .event-panel { flex: 1 1 auto; }
    .center-panel { flex: 0 0 auto; }
    .section-head { display: flex; justify-content: space-between; gap: 12px; padding: 12px 14px; border-bottom: 1px solid var(--line); text-transform: uppercase; letter-spacing: .12em; font-size: 12px; color: #b9c7b2; min-height: 42px; align-items: center; }
    .section-actions { display: flex; align-items: center; gap: 10px; flex-wrap: wrap; justify-content: flex-end; }
    #eventCount { white-space: nowrap; font-size: 11px; flex-shrink: 0; letter-spacing: .06em; }
    .log { flex: 1 1 auto; height: calc(100vh - 390px); min-height: 300px; overflow: auto; padding: 10px 0; background: #050704; }
    .log-line { display: grid; grid-template-columns: 74px minmax(0, 1fr); gap: 4px 12px; padding: 8px 12px; border-bottom: 1px solid rgb(99 255 143 / 8%); font-size: 12px; line-height: 1.35; }
    .log-time { color: #8a9a82; white-space: nowrap; }
    .log-main { min-width: 0; display: flex; flex-direction: column; gap: 4px; }
    .log-tags { display: flex; flex-wrap: wrap; align-items: center; gap: 4px; }
    .log-detail { color: #dcebd4; word-break: break-word; }
    .matrix-wrap { overflow: auto; max-height: calc(100vh - 310px); min-height: 440px; }
    .matrix { display: grid; gap: 7px; padding: 14px; min-width: 760px; }
    .cell { min-height: 58px; border: 1px solid #26321f; background: #0a0f08; border-radius: 2px; padding: 8px; position: relative; overflow: hidden; transition: transform .12s ease, border-color .12s ease, filter .12s ease; }
    .cell:not(.corner):not(.col-head):not(.row-head):hover { transform: translateY(-2px); border-color: #d9ffd1; z-index: 3; }
    .corner, .col-head, .row-head { background: #121a10; color: #aab7a3; border-color: #34402d; text-transform: uppercase; letter-spacing: .1em; font-size: 11px; font-weight: 700; }
    .row-head { position: sticky; left: 0; z-index: 2; }
    .col-head { position: sticky; top: 0; z-index: 2; min-height: 68px; }
    .corner { position: sticky; top: 0; left: 0; z-index: 4; }
    .cell strong { display: block; font-size: 12px; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
    .cell small { color: #c1ccb9; display: block; margin-top: 5px; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
    .state-healthy { background: linear-gradient(135deg, rgb(99 255 143 / 34%), rgb(16 40 19 / 88%)); border-color: rgb(99 255 143 / 75%); box-shadow: inset 0 0 24px rgb(99 255 143 / 15%); }
    .state-degraded { background: linear-gradient(135deg, rgb(255 207 90 / 35%), rgb(49 32 10 / 88%)); border-color: rgb(255 207 90 / 78%); }
    .state-down { background: linear-gradient(135deg, rgb(255 77 77 / 42%), rgb(52 8 8 / 90%)); border-color: rgb(255 77 77 / 85%); animation: alarm 1.1s infinite alternate; }
    .state-stale { background: linear-gradient(135deg, rgb(116 128 111 / 26%), rgb(17 20 16 / 90%)); border-color: rgb(116 128 111 / 75%); filter: grayscale(.4); }
    .state-initializing { background: linear-gradient(135deg, rgb(185 156 255 / 30%), rgb(31 22 54 / 90%)); border-color: rgb(185 156 255 / 80%); }
    .empty { opacity: .24; background: repeating-linear-gradient(135deg, #11170f, #11170f 6px, #0b1009 6px, #0b1009 12px); }
    .log-line:hover { background: rgb(99 255 143 / 6%); }
    .tag { text-transform: uppercase; font-weight: 800; }
    .tag.from { color: #8a9a82; font-weight: 600; }
    .tag.arrow { color: #5f6b59; font-weight: 400; }
    .tag.healthy { color: var(--green); } .tag.degraded { color: var(--amber); } .tag.down { color: var(--red); } .tag.stale { color: var(--gray); } .tag.initializing { color: var(--violet); }
    .inspector { padding: 12px 14px; border-top: 1px solid var(--line); min-height: 92px; color: #dcebd4; }
    .flow-rail { display: grid; grid-template-columns: repeat(3, minmax(0, 1fr)); gap: 6px; padding: 10px 12px; border-bottom: 1px solid var(--line); background: #080b07; }
    .flow-step { min-width: 0; border: 1px solid #2a3524; background: #0a0f08; color: #8a9a82; padding: 10px 12px; border-radius: 2px; cursor: pointer; text-align: left; display: flex; flex-direction: column; gap: 4px; font: inherit; transition: border-color .15s ease, background .15s ease, color .15s ease; }
    .flow-step:hover:not(.active) { border-color: #44553a; color: #dcebd4; }
    .flow-step.active { border-color: var(--green); color: var(--green); background: rgb(99 255 143 / 8%); box-shadow: inset 0 0 18px rgb(99 255 143 / 6%); }
    .flow-step-num { font-size: 10px; letter-spacing: .14em; opacity: .75; text-transform: uppercase; }
    .flow-step-label { font-size: 11px; font-weight: 700; letter-spacing: .02em; line-height: 1.3; text-transform: lowercase; }
    .log-context { padding: 8px 12px; border-bottom: 1px solid var(--line); font-size: 11px; color: #8a9a82; background: #080b07; line-height: 1.45; }
    .log-context strong { color: #b9c7b2; font-weight: 600; }
    .tag.queue-enqueue { color: var(--amber); }
    .tag.queue-topic { color: #8a9a82; font-weight: 600; }
    .center-status { font-size: 10px; color: var(--green); letter-spacing: .14em; }
    .center-hint { padding: 8px 14px; font-size: 11px; color: #8a9a82; border-bottom: 1px solid var(--line); }
    .center-feed { max-height: 160px; min-height: 80px; overflow: auto; padding: 8px; background: #050704; display: flex; flex-direction: column; gap: 6px; }
    .center-line { border: 1px solid #27311f; background: #0a0f08; border-radius: 2px; padding: 8px 10px; font-size: 11px; line-height: 1.35; }
    .center-line-head { display: flex; flex-wrap: wrap; gap: 5px; align-items: center; margin-bottom: 4px; }
    .center-workload { color: #f6ffe9; font-weight: 700; text-transform: uppercase; }
    .center-line-body { color: #dcebd4; word-break: break-word; }
    .center-line-foot { margin-top: 4px; color: #8a9a82; font-size: 10px; text-transform: uppercase; letter-spacing: .08em; }
    .center-panel.live { border-color: rgb(127 212 255 / 45%); box-shadow: 0 0 24px rgb(127 212 255 / 8%); }
    .flow-step.has-unseen { position: relative; }
    .flow-step.has-unseen::after { content: ""; position: absolute; top: 8px; right: 8px; width: 6px; height: 6px; border-radius: 50%; background: var(--amber); box-shadow: 0 0 8px rgb(255 207 90 / 55%); }
    .toast-stack { position: fixed; right: 18px; bottom: 18px; z-index: 100; display: flex; flex-direction: column-reverse; gap: 10px; width: min(380px, calc(100vw - 36px)); pointer-events: none; }
    .toast { pointer-events: auto; border: 1px solid #33402a; background: color-mix(in srgb, #0d120b 94%, transparent); border-radius: 8px; padding: 14px 16px; box-shadow: 0 18px 50px rgb(0 0 0 / 58%), inset 0 1px 0 rgb(255 255 255 / 4%); animation: toast-in .35s cubic-bezier(.21, 1.02, .73, 1); border-left: 3px solid #7fd4ff; }
    .toast.leaving { animation: toast-out .28s ease forwards; }
    .toast-head { display: flex; flex-wrap: wrap; align-items: center; gap: 6px; margin-bottom: 6px; }
    .toast-title { color: #f6ffe9; font-size: 12px; font-weight: 700; text-transform: uppercase; letter-spacing: .05em; }
    .toast-dest { border: 1px solid #33402a; border-radius: 4px; padding: 2px 7px; font-size: 10px; color: #7fd4ff; text-transform: uppercase; letter-spacing: .08em; }
    .toast-body { color: #dcebd4; font-size: 12px; line-height: 1.4; word-break: break-word; }
    .toast-foot { margin-top: 8px; font-size: 10px; color: #8a9a82; text-transform: uppercase; letter-spacing: .1em; }
    @keyframes toast-in { from { opacity: 0; transform: translateY(14px) scale(.96); } to { opacity: 1; transform: translateY(0) scale(1); } }
    @keyframes toast-out { to { opacity: 0; transform: translateY(10px) scale(.96); } }
    @keyframes alarm { from { box-shadow: inset 0 0 18px rgb(255 77 77 / 14%); } to { box-shadow: inset 0 0 34px rgb(255 77 77 / 30%), 0 0 18px rgb(255 77 77 / 18%); } }
    @media (max-width: 980px) { header, .workspace { grid-template-columns: 1fr; } .summary { grid-template-columns: repeat(2, 1fr); } .log { height: 280px; min-height: 280px; } .flow-step-label { font-size: 10px; } }
  </style>
</head>
<body>
  <main>
    <header>
      <div>
        <p class="eyebrow">Control plane telemetry map</p>
        <h1>Live fleet grid.</h1>
      </div>
      <div class="connection" id="connection">connecting</div>
    </header>

    <section class="panel cta-bar" id="simulationCta">
      <div class="cta-left">
        <strong>Customer-cloud telemetry</strong>
        <span class="muted">Continuous agent simulation</span>
      </div>
      <div class="seg-control" id="simulationControl" role="group" aria-label="Simulation">
        <button class="seg-option" id="simulationStart" type="button">start</button>
        <button class="seg-option active-warn" id="simulationStop" type="button">stop</button>
      </div>
    </section>

    <section class="panel toolbar">
      <select id="tenant"><option>tenant-a</option><option>tenant-b</option><option>noisy</option></select>
      <select id="cloud"><option>aws</option><option>gcp</option><option>azure</option></select>
      <select id="cluster"><option>cluster-1</option><option>cluster-2</option></select>
      <select id="workload"><option>manual-demo</option><option>api</option><option>checkout</option><option>billing</option><option>worker</option><option>search</option></select>
      <button data-scenario="healthy">healthy</button>
      <button data-scenario="degraded">degraded</button>
      <button data-scenario="down">down</button>
      <button data-scenario="stale">pause for stale</button>
      <button data-scenario="recovery">recovery</button>
      <button data-scenario="multi-cloud">seed multi-cloud fleet</button>
      <button data-scenario="noisy">noisy tenant burst</button>
      <span class="muted">latest latency: <strong id="latency">n/a</strong></span>
    </section>

    <section class="summary" id="summary"></section>

    <section class="workspace">
      <div class="panel">
        <div class="section-head"><span>service x cloud/cluster matrix</span><span id="matrixMeta">0 cells</span></div>
        <div class="matrix-wrap"><div class="matrix" id="matrix"></div></div>
        <div class="inspector" id="inspector">Hover a cell for workload details.</div>
      </div>
      <div class="side-column">
        <div class="panel event-panel">
          <div class="section-head"><span>live logs</span><span id="eventCount">0 changes</span></div>
          <div class="flow-rail" id="logModeControl" role="tablist" aria-label="Telemetry pipeline logs">
            <button class="flow-step" id="logModeRaw" type="button" role="tab" data-mode="raw"><span class="flow-step-num">step 1</span><span class="flow-step-label">raw metric updates</span></button>
            <button class="flow-step active" id="logModeHealth" type="button" role="tab" data-mode="health"><span class="flow-step-num">step 2</span><span class="flow-step-label">health state changes</span></button>
            <button class="flow-step" id="logModeJobs" type="button" role="tab" data-mode="jobs"><span class="flow-step-num">step 3</span><span class="flow-step-label">notification jobs</span></button>
          </div>
          <div class="log-context" id="logContext"></div>
          <div class="log" id="eventLog"></div>
        </div>
        <div class="panel center-panel" id="centerPanel">
          <div class="section-head"><span>notification center</span><span class="center-status" id="centerStatus">listening</span></div>
          <div class="center-hint">Toasts fade. Session feed lists every delivery this visit.</div>
          <div class="center-feed" id="centerFeed"></div>
        </div>
      </div>
    </section>
  </main>
  <div class="toast-stack" id="toastStack" aria-live="polite" aria-label="Notification dispatches"></div>
  <script>
    const staleThresholdMs = ${staleThresholdMs};
    const states = ["healthy", "degraded", "down", "stale", "initializing"];
    const byWorkload = new Map();
    const changeEvents = [];
    const rawEvents = [];
    const queueEvents = [];
    const sessionDeliveryFeed = [];
    let sessionDispatches = 0;
    let totalDispatches = 0;
    const seenDispatches = new Set();
    let simulationEnabled = false;
    let logMode = "health";
    let jobsUnseen = 0;
    const logContextCopy = {
      raw: "<strong>topic raw-health-observations</strong> · customer-cloud agent metrics ingested through the gateway before health evaluation",
      health: "<strong>topic workload-health</strong> · evaluator output after classifying replica, probe, and latency signals into fleet health states",
      jobs: "<strong>topic notification-jobs</strong> · jobs only on meaningful transitions (degraded, down, stale, recovery) with 30s cooldown · enqueued here, delivered as toasts",
    };
    let simulationBusy = false;
    let source;
    let snapshotLoaded = false;
    let snapshotRequest = 0;
    let matrixSignature = "";
    let hoveredWorkloadKey = "";
    const lastSummaryCounts = Object.fromEntries(states.map((state) => [state, -1]));
    const summaryFlashTimers = new Map();

    logModeRaw.addEventListener("click", () => setLogMode("raw"));
    logModeHealth.addEventListener("click", () => setLogMode("health"));
    logModeJobs.addEventListener("click", () => setLogMode("jobs"));

    function setLogMode(mode) {
      logMode = mode;
      if (mode === "jobs") {
        jobsUnseen = 0;
        logModeJobs.classList.remove("has-unseen");
      }
      logModeRaw.classList.toggle("active", logMode === "raw");
      logModeHealth.classList.toggle("active", logMode === "health");
      logModeJobs.classList.toggle("active", logMode === "jobs");
      render();
    }

    function renderLogContext() {
      if (logMode === "jobs") {
        logContext.innerHTML = logContextCopy.jobs + " <span class=\"muted\">(" + queueEvents.length + " enqueued, " + sessionDispatches + " delivered)</span>";
        return;
      }
      logContext.innerHTML = logContextCopy[logMode];
    }

    simulationStart.addEventListener("click", () => void setSimulation(true));
    simulationStop.addEventListener("click", () => void setSimulation(false));

    document.querySelectorAll("button[data-scenario]").forEach((button) => {
      button.addEventListener("click", async () => {
        button.disabled = true;
        await fetch("/api/simulator/scenarios/" + button.dataset.scenario, {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ tenantId: tenant.value, cloudId: cloud.value, clusterId: cloud.value + "-" + cluster.value, workloadId: workload.value })
        }).catch((error) => alert(error.message));
        button.disabled = false;
      });
    });

    tenant.addEventListener("change", () => {
      snapshotRequest = 0;
      matrixSignature = "";
      hoveredWorkloadKey = "";
      delete summary.dataset.ready;
      summary.innerHTML = "";
      for (const state of states) lastSummaryCounts[state] = -1;
      for (const timer of summaryFlashTimers.values()) clearTimeout(timer);
      summaryFlashTimers.clear();
      changeEvents.length = 0;
      rawEvents.length = 0;
      queueEvents.length = 0;
      sessionDeliveryFeed.length = 0;
      sessionDispatches = 0;
      totalDispatches = 0;
      seenDispatches.clear();
      jobsUnseen = 0;
      toastStack.innerHTML = "";
      logModeJobs.classList.remove("has-unseen");
      connect();
      void loadSnapshot({ log: true });
      void loadDispatchCount();
    });

    async function loadSimulationStatus() {
      try {
        const status = await fetch("/api/simulator/control").then((response) => response.json());
        updateSimulationStatus(status);
      } catch {
        updateSimulationStatus({ enabled: false, unavailable: true, error: "Check SIMULATOR_URL" });
      }
    }

    async function setSimulation(enabled) {
      if (simulationBusy || simulationEnabled === enabled) return;
      simulationBusy = true;
      simulationStart.disabled = true;
      simulationStop.disabled = true;
      try {
        const status = await fetch("/api/simulator/control", {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ enabled })
        }).then((response) => response.json());
        updateSimulationStatus(status);
        addEvent({ state: status.enabled ? "healthy" : "stale", workloadId: "simulator", reason: status.enabled ? "simulation telemetry enabled" : "simulation telemetry paused", cloudId: "control", clusterId: "runtime", version: 0, lastSeenAt: new Date().toISOString(), control: true });
        render();
      } catch {
        updateSimulationStatus({ enabled: false, unavailable: true, error: "Check SIMULATOR_URL" });
      } finally {
        simulationBusy = false;
        simulationStart.disabled = false;
        simulationStop.disabled = false;
      }
    }

    function updateSimulationStatus(status) {
      simulationEnabled = status.enabled === true;
      simulationCta.classList.toggle("on", simulationEnabled);
      simulationStart.classList.toggle("active", simulationEnabled);
      simulationStart.classList.toggle("active-warn", false);
      simulationStop.classList.toggle("active-warn", !simulationEnabled);
      simulationStop.classList.toggle("active", false);
      const unavailable = status.unavailable === true;
      simulationStart.disabled = unavailable || simulationBusy;
      simulationStop.disabled = unavailable || simulationBusy;
      simulationControl.title = unavailable ? "Check SIMULATOR_URL env on web service. Error: " + (status.error || "connection refused") : simulationEnabled ? "Simulation is running" : "Simulation is stopped";
    }

    async function loadSnapshot(options = {}) {
      const requestId = ++snapshotRequest;
      const response = await fetch("/api/fleet?tenantId=" + tenant.value);
      const snapshot = await response.json();
      if (requestId !== snapshotRequest) return;
      byWorkload.clear();
      snapshot.workloads.forEach((item) => byWorkload.set(key(item), item));
      if (options.log === true) {
        addEvent({ state: "initializing", workloadId: "snapshot", reason: "loaded " + snapshot.workloads.length + " workloads for " + tenant.value, cloudId: "control", clusterId: "fleet", version: 0, lastSeenAt: snapshot.serverTime, control: true });
      }
      render();
    }

    async function loadDispatchCount() {
      try {
        const response = await fetch("/api/notifications?tenantId=" + tenant.value);
        const snapshot = await response.json();
        totalDispatches = Number(snapshot.total ?? 0);
        renderCenterStatus();
        renderCenterFeed();
      } catch { /* ignore */ }
    }

    function connect() {
      if (source) source.close();
      connection.textContent = "connecting";
      source = new EventSource("/api/fleet/events?tenantId=" + tenant.value);
      source.addEventListener("connected", () => {
        connection.textContent = "connected";
        if (snapshotLoaded) void loadSnapshot();
        snapshotLoaded = true;
      });
      source.addEventListener("error", () => connection.textContent = "reconnecting");
      source.addEventListener("workload", (message) => {
        const event = JSON.parse(message.data);
        const existing = byWorkload.get(key(event));
        if (existing && event.version > existing.version + 2) void loadSnapshot();
        const applied = !existing || event.version > existing.version;
        if (applied) byWorkload.set(key(event), event);
        if (applied) {
          const fromState = existing?.state;
          const isChange = !existing || fromState !== event.state;
          addEvent({ ...event, fromState, isChange });
          if (event.gatewayReceivedAt) latency.textContent = (Date.now() - Date.parse(event.gatewayReceivedAt)) + " ms";
        }
        render();
      });
      source.addEventListener("notification-queued", (message) => {
        const event = JSON.parse(message.data);
        addQueueEvent(event);
        if (logMode !== "jobs") {
          jobsUnseen += 1;
          logModeJobs.classList.add("has-unseen");
        } else {
          renderEventLog();
        }
      });
      source.addEventListener("notification-dispatched", (message) => {
        const dispatch = JSON.parse(message.data);
        addCenterDispatch(dispatch);
      });
    }

    function render() {
      renderLogContext();
      renderFleet();
      renderEventLog();
      renderCenterStatus();
    }

    function renderFleet() {
      const items = Array.from(byWorkload.values());
      const columns = Array.from(new Set(items.map((item) => item.cloudId + " / " + item.clusterId))).sort();
      const rows = Array.from(new Set(items.map((item) => item.workloadId))).sort();
      renderSummary(items);
      matrixMeta.textContent = items.length + " workloads / " + columns.length + " clusters";
      const nextSignature = columns.join("\n") + "\n" + rows.join("\n") + "\n" + items.map((item) => key(item) + ":" + item.state + ":" + item.version).sort().join("\n");
      if (nextSignature !== matrixSignature) {
        matrixSignature = nextSignature;
        matrix.style.gridTemplateColumns = "170px repeat(" + Math.max(columns.length, 1) + ", minmax(138px, 1fr))";
        let html = "<div class=\"cell corner\">workload</div>" + columns.map((column) => "<div class=\"cell col-head\">" + column + "</div>").join("");
        for (const row of rows) {
          html += "<div class=\"cell row-head\">" + row + "</div>";
          for (const column of columns) {
            const item = items.find((candidate) => candidate.workloadId === row && candidate.cloudId + " / " + candidate.clusterId === column);
            html += item ? cellHtml(item) : "<div class=\"cell empty\"></div>";
          }
        }
        matrix.innerHTML = html || "<div class=\"cell corner\">waiting for telemetry</div>";
      } else {
        updateMatrixTelemetry(items);
      }
      if (hoveredWorkloadKey) inspect(byWorkload.get(hoveredWorkloadKey));
    }

    function ensureSummary() {
      if (summary.dataset.ready === "1") return;
      summary.innerHTML = states.map((state) => "<div class=\"stat " + state + "\" data-state=\"" + state + "\"><span class=\"stat-label\">" + state + "</span><strong class=\"stat-value\">0</strong></div>").join("");
      summary.dataset.ready = "1";
    }

    function flashStat(state) {
      const el = summary.querySelector('[data-state="' + state + '"]');
      if (!el) return;
      el.classList.add("flash");
      const existing = summaryFlashTimers.get(state);
      if (existing) clearTimeout(existing);
      summaryFlashTimers.set(state, setTimeout(() => {
        el.classList.remove("flash");
        summaryFlashTimers.delete(state);
      }, 1_600));
    }

    function renderSummary(items) {
      ensureSummary();
      for (const state of states) {
        const count = items.filter((item) => item.state === state).length;
        const el = summary.querySelector('[data-state="' + state + '"]');
        if (!el) continue;
        const valueEl = el.querySelector(".stat-value");
        if (!valueEl) continue;
        const previous = lastSummaryCounts[state];
        if (previous !== -1 && previous !== count) flashStat(state);
        valueEl.textContent = String(count);
        lastSummaryCounts[state] = count;
      }
    }

    function updateMatrixTelemetry(items) {
      for (const item of items) {
        const cell = matrix.querySelector('[data-key="' + key(item) + '"]');
        if (!cell) continue;
        const label = cell.querySelector("small");
        if (label) label.textContent = telemetryLabel(item);
      }
    }

    function bindMatrixEvents() {
      matrix.addEventListener("mouseover", (event) => {
        const cell = event.target.closest("[data-key]");
        if (!cell) return;
        hoveredWorkloadKey = cell.dataset.key;
        inspect(byWorkload.get(hoveredWorkloadKey));
      });
      matrix.addEventListener("mouseleave", (event) => {
        const next = event.relatedTarget;
        if (next && matrix.contains(next) && next.closest("[data-key]")) return;
        hoveredWorkloadKey = "";
      });
    }

    function renderEventLog() {
      if (logMode === "jobs") {
        eventCount.textContent = queueEvents.length + " jobs";
        eventLog.innerHTML = queueEvents.map((event) => queueLineHtml(event)).join("");
        return;
      }
      const visibleEvents = logMode === "raw" ? rawEvents : changeEvents;
      eventCount.textContent = visibleEvents.length + (logMode === "raw" ? " metrics" : " changes");
      eventLog.innerHTML = visibleEvents.map((event) => {
        const tag = event.fromState && event.fromState !== event.state
          ? "<div class=\"log-tags\"><span class=\"tag from\">" + event.fromState + "</span><span class=\"tag arrow\">→</span><span class=\"tag " + event.state + "\">" + event.state + "</span></div>"
          : "<div class=\"log-tags\"><span class=\"tag " + event.state + "\">" + event.state + "</span></div>";
        return "<div class=\"log-line\"><span class=\"log-time\">" + new Date(event.at).toLocaleTimeString() + "</span><div class=\"log-main\">" + tag + "<div class=\"log-detail\">" + event.cloudId + "/" + event.clusterId + "/" + event.workloadId + " - " + event.reason + "</div></div></div>";
      }).join("");
    }

    function queueLineHtml(event) {
      const job = event.job;
      const transition = job.transition
        ? "<span class=\"tag from\">" + job.transition.from + "</span><span class=\"tag arrow\">→</span><span class=\"tag " + job.transition.to + "\">" + job.transition.to + "</span>"
        : "";
      return "<div class=\"log-line\"><span class=\"log-time\">" + new Date(event.at).toLocaleTimeString() + "</span><div class=\"log-main\"><div class=\"log-tags\"><span class=\"tag queue-enqueue\">enqueue</span><span class=\"tag queue-topic\">" + event.topic + "</span>" + transition + "</div><div class=\"log-detail\">" + job.cloudId + "/" + job.clusterId + "/" + job.workloadId + " → " + job.destination.target + " · " + job.reason + "</div></div></div>";
    }

    function renderCenterStatus() {
      centerStatus.textContent = totalDispatches + " total, " + sessionDispatches + " this session";
    }

    function renderCenterFeed() {
      centerFeed.innerHTML = sessionDeliveryFeed.length
        ? sessionDeliveryFeed.map((item) => centerLineHtml(item)).join("")
        : "<div class=\"center-line\"><div class=\"center-line-body muted\">Worker deliveries appear here. Jobs tab shows enqueued; this feed shows delivered.</div></div>";
    }

    function centerLineHtml(item) {
      const transition = item.transition
        ? "<span class=\"tag from\">" + item.transition.from + "</span><span class=\"tag arrow\">→</span><span class=\"tag " + item.transition.to + "\">" + item.transition.to + "</span>"
        : "";
      return "<div class=\"center-line\"><div class=\"center-line-head\"><span class=\"center-workload\">" + item.workloadId + "</span>" + transition + "<span class=\"toast-dest\">" + item.destination.target + "</span></div><div class=\"center-line-body\">" + item.cloudId + "/" + item.clusterId + " — " + item.reason + "</div><div class=\"center-line-foot\">" + new Date(item.at).toLocaleTimeString() + " · " + item.status + "</div></div>";
    }

    function addCenterDispatch(dispatch) {
      if (seenDispatches.has(dispatch.jobId)) return;
      seenDispatches.add(dispatch.jobId);
      sessionDispatches += 1;
      totalDispatches += 1;
      sessionDeliveryFeed.unshift({
        at: dispatch.deliveredAt ?? new Date().toISOString(),
        jobId: dispatch.jobId,
        workloadId: dispatch.workloadId,
        cloudId: dispatch.cloudId,
        clusterId: dispatch.clusterId,
        reason: dispatch.reason,
        destination: dispatch.destination,
        status: dispatch.status ?? "delivered",
        transition: dispatch.transition ?? null,
      });
      if (sessionDeliveryFeed.length > 60) sessionDeliveryFeed.pop();
      centerPanel.classList.add("live");
      setTimeout(() => centerPanel.classList.remove("live"), 1_200);
      renderCenterStatus();
      renderCenterFeed();
      if (logMode === "jobs") renderEventLog();
      showDispatchToast(dispatch);
    }

    function showDispatchToast(dispatch) {
      const toast = document.createElement("div");
      toast.className = "toast";
      const transition = dispatch.transition
        ? "<span class=\"tag from\">" + dispatch.transition.from + "</span><span class=\"tag arrow\">→</span><span class=\"tag " + dispatch.transition.to + "\">" + dispatch.transition.to + "</span>"
        : "";
      toast.innerHTML = "<div class=\"toast-head\"><span class=\"toast-title\">" + dispatch.workloadId + "</span>" + transition + "<span class=\"toast-dest\">" + dispatch.destination.target + "</span></div><div class=\"toast-body\">" + dispatch.cloudId + "/" + dispatch.clusterId + " — " + dispatch.reason + "</div><div class=\"toast-foot\">notification-worker · " + (dispatch.status ?? "delivered") + "</div>";
      toastStack.prepend(toast);
      while (toastStack.children.length > 6) {
        const oldest = toastStack.lastElementChild;
        if (oldest) dismissToast(oldest);
      }
      const timer = setTimeout(() => dismissToast(toast), 20_000);
      toast.addEventListener("click", () => {
        clearTimeout(timer);
        dismissToast(toast);
      });
    }

    function dismissToast(toast) {
      if (toast.classList.contains("leaving")) return;
      toast.classList.add("leaving");
      toast.addEventListener("animationend", () => toast.remove(), { once: true });
    }

    function addQueueEvent(event) {
      queueEvents.unshift({
        at: event.at ?? new Date().toISOString(),
        topic: event.topic ?? "notification-jobs",
        job: event.job,
      });
      if (queueEvents.length > 80) queueEvents.pop();
    }

    function cellHtml(item) {
      return "<div class=\"cell state-" + item.state + "\" data-key=\"" + key(item) + "\" title=\"" + item.reason.replaceAll("\"", "'") + "\"><strong>" + item.state + "</strong><small>" + telemetryLabel(item) + "</small></div>";
    }

    function inspect(item) {
      if (!item) return;
      inspector.innerHTML = "<strong>" + item.cloudId + " / " + item.clusterId + " / " + item.workloadId + "</strong><br><span class=\"tag " + item.state + "\">" + item.state + "</span> <span class=\"muted\">" + telemetryLabel(item) + "</span><br>" + item.reason + "<br><span class=\"muted\">observed " + new Date(item.observedAt).toLocaleTimeString() + "</span>";
    }

    function addEvent(event) {
      const entry = {
        at: new Date().toISOString(),
        state: event.state,
        fromState: event.fromState,
        isChange: event.isChange === true,
        control: event.control === true,
        cloudId: event.cloudId,
        clusterId: event.clusterId,
        workloadId: event.workloadId,
        version: event.version,
        reason: event.reason,
      };
      rawEvents.unshift(entry);
      if (rawEvents.length > 160) rawEvents.pop();
      if (entry.isChange || entry.control) {
        changeEvents.unshift(entry);
        if (changeEvents.length > 160) changeEvents.pop();
      }
    }

    function key(item) { return item.tenantId + "/" + item.cloudId + "/" + item.clusterId + "/" + item.workloadId; }
    function telemetryLabel(item) {
      if (item.state === "stale") return "stale";
      const ageMs = Date.now() - Date.parse(item.lastSeenAt);
      if (ageMs <= staleThresholdMs) return "live";
      return Math.max(0, Math.round(ageMs / 1000)) + "s ago";
    }
    setInterval(() => renderFleet(), 1000);
    setInterval(loadSimulationStatus, 10_000);
    bindMatrixEvents();
    setLogMode("health");
    connect(); loadSnapshot({ log: true }); loadSimulationStatus(); loadDispatchCount();
  </script>
</body>
</html>`;

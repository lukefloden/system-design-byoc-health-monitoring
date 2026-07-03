import { rawHealthObservationSchema, workloadHealthEvaluatedSchema, workloadKey, type RawHealthObservation } from "@byoc/contracts";
import { listDeliveries, listFleet, migrate } from "@byoc/database";
import { createConsumer, parseMessage, topics } from "@byoc/kafka";
import { Hono } from "hono";

await migrate();

const app = new Hono();
const subscribers = new Map<string, Set<ReadableStreamDefaultController<Uint8Array>>>();
const encoder = new TextEncoder();
const sequenceByWorkload = new Map<string, number>();
const gatewayUrl = process.env.GATEWAY_URL ?? "http://localhost:3001";
const tenantKeys = parseTenantKeys(process.env.TENANT_API_KEYS ?? "tenant-a:dev-key-a,tenant-b:dev-key-b,noisy:dev-key-noisy");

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
  const deliveries = await listDeliveries(tenantId);
  return c.json({ tenantId, serverTime: new Date().toISOString(), deliveries });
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
      sendObservation("noisy", createObservation({ tenantId: "noisy", cloudId: "aws", clusterId: `aws-cluster-${(index % 3) + 1}`, workloadId: `batch-${index % 12}` })),
    );
    const results = await Promise.allSettled(requests);
    return c.json({ scenario, sent: results.filter((result) => result.status === "fulfilled").length, attempted: results.length });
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

const consumer = await createConsumer("web-realtime", process.env.REALTIME_GROUP_ID ?? "web-realtime", topics.health);
await consumer.run({
  eachMessage: async (payload) => {
    const event = workloadHealthEvaluatedSchema.parse(parseMessage(payload));
    publish(event.tenantId, "workload", event);
  },
});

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

const dashboardHtml = String.raw`<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>BYOC Fleet Health</title>
  <style>
    :root { color-scheme: dark; font-family: Inter, ui-sans-serif, system-ui, -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif; background: #080b12; color: #e9eefb; }
    body { margin: 0; min-height: 100vh; background: radial-gradient(circle at 20% 0%, #19325f 0, transparent 32rem), #080b12; }
    main { width: min(1180px, calc(100vw - 32px)); margin: 0 auto; padding: 32px 0; }
    header { display: flex; justify-content: space-between; gap: 20px; align-items: flex-start; margin-bottom: 24px; }
    h1 { font-size: clamp(32px, 6vw, 72px); line-height: .9; letter-spacing: -0.06em; margin: 0; }
    .panel { background: color-mix(in srgb, #111827 86%, transparent); border: 1px solid #263248; border-radius: 24px; box-shadow: 0 24px 90px rgb(0 0 0 / 35%); }
    .toolbar { display: flex; flex-wrap: wrap; gap: 10px; padding: 16px; margin-bottom: 18px; align-items: center; }
    select, button { border: 1px solid #334155; background: #0f172a; color: #e2e8f0; padding: 10px 12px; border-radius: 999px; font: inherit; }
    button { cursor: pointer; }
    button:hover { background: #1e293b; transform: translateY(-1px); }
    .summary { display: grid; grid-template-columns: repeat(5, minmax(120px, 1fr)); gap: 12px; margin-bottom: 18px; }
    .stat { padding: 16px; }
    .stat strong { display: block; font-size: 34px; line-height: 1; }
    .grid { display: grid; grid-template-columns: 1.7fr .9fr; gap: 18px; }
    table { width: 100%; border-collapse: collapse; }
    th, td { padding: 14px 16px; border-bottom: 1px solid #243044; text-align: left; vertical-align: top; }
    th { color: #94a3b8; font-size: 12px; text-transform: uppercase; letter-spacing: .08em; }
    .pill { display: inline-flex; align-items: center; border-radius: 999px; padding: 5px 9px; font-weight: 700; font-size: 12px; text-transform: uppercase; }
    .group-row td { background: #0b1220; color: #bfdbfe; font-weight: 800; letter-spacing: .04em; text-transform: uppercase; font-size: 12px; }
    .healthy { background: #064e3b; color: #9ff0c8; } .degraded { background: #713f12; color: #fde68a; } .down { background: #7f1d1d; color: #fecaca; } .stale { background: #334155; color: #cbd5e1; } .initializing { background: #312e81; color: #c4b5fd; }
    .muted { color: #94a3b8; }
    .connection { font-size: 13px; padding: 8px 12px; border-radius: 999px; border: 1px solid #334155; }
    #latency { color: #a7f3d0; }
    @media (max-width: 860px) { header, .grid { grid-template-columns: 1fr; display: grid; } .summary { grid-template-columns: repeat(2, 1fr); } th:nth-child(4), td:nth-child(4) { display: none; } }
  </style>
</head>
<body>
  <main>
    <header>
      <div>
        <p class="muted">multi-tenant control plane prototype</p>
        <h1>Fleet health, from observation to dashboard.</h1>
      </div>
      <div class="connection" id="connection">connecting</div>
    </header>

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
    <section class="grid">
      <div class="panel"><table><thead><tr><th>Workload</th><th>State</th><th>Reason</th><th>Freshness</th><th>Version</th></tr></thead><tbody id="workloads"></tbody></table></div>
      <div class="panel"><table><thead><tr><th>Notifications</th></tr></thead><tbody id="notifications"></tbody></table></div>
    </section>
  </main>
  <script>
    const states = ["healthy", "degraded", "down", "stale", "initializing"];
    const byWorkload = new Map();
    let source;

    document.querySelectorAll("button[data-scenario]").forEach((button) => {
      button.addEventListener("click", async () => {
        button.disabled = true;
        await fetch("/api/simulator/scenarios/" + button.dataset.scenario, {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ tenantId: tenant.value, cloudId: cloud.value, clusterId: cloud.value + "-" + cluster.value, workloadId: workload.value })
        }).catch((error) => alert(error.message));
        button.disabled = false;
        setTimeout(loadNotifications, 800);
      });
    });

    tenant.addEventListener("change", () => { connect(); loadSnapshot(); loadNotifications(); });

    async function loadSnapshot() {
      const response = await fetch("/api/fleet?tenantId=" + tenant.value);
      const snapshot = await response.json();
      byWorkload.clear();
      snapshot.workloads.forEach((item) => byWorkload.set(key(item), item));
      render();
    }

    async function loadNotifications() {
      const response = await fetch("/api/notifications?tenantId=" + tenant.value);
      const snapshot = await response.json();
      notifications.innerHTML = snapshot.deliveries.map((item) => "<tr><td><strong>" + item.cloudId + " / " + item.clusterId + " / " + item.workloadId + "</strong><br><span class=\"muted\">" + item.reason + "<br>" + new Date(item.deliveredAt).toLocaleTimeString() + "</span></td></tr>").join("") || "<tr><td class=\"muted\">no deliveries yet</td></tr>";
    }

    function connect() {
      if (source) source.close();
      connection.textContent = "connecting";
      source = new EventSource("/api/fleet/events?tenantId=" + tenant.value);
      source.addEventListener("connected", () => connection.textContent = "connected");
      source.addEventListener("error", () => connection.textContent = "reconnecting");
      source.addEventListener("workload", (message) => {
        const event = JSON.parse(message.data);
        const existing = byWorkload.get(key(event));
        if (existing && event.version > existing.version + 2) loadSnapshot();
        if (!existing || event.version > existing.version) byWorkload.set(key(event), event);
        if (event.gatewayReceivedAt) latency.textContent = (Date.now() - Date.parse(event.gatewayReceivedAt)) + " ms";
        render();
        loadNotifications();
      });
    }

    function render() {
      const items = Array.from(byWorkload.values());
      summary.innerHTML = states.map((state) => "<div class=\"panel stat\"><span class=\"muted\">" + state + "</span><strong>" + items.filter((item) => item.state === state).length + "</strong></div>").join("");
      let currentGroup = "";
      workloads.innerHTML = items.map((item) => {
        const group = item.cloudId + " / " + item.clusterId;
        const heading = group === currentGroup ? "" : "<tr class=\"group-row\"><td colspan=\"5\">" + group + "</td></tr>";
        currentGroup = group;
        return heading + "<tr><td><strong>" + item.workloadId + "</strong><br><span class=\"muted\">" + item.tenantId + "</span></td><td><span class=\"pill " + item.state + "\">" + item.state + "</span></td><td>" + item.reason + "</td><td>" + freshness(item) + "</td><td>" + item.version + "</td></tr>";
      }).join("") || "<tr><td colspan=\"5\" class=\"muted\">No workloads yet. Run a scenario.</td></tr>";
    }

    function key(item) { return item.tenantId + "/" + item.cloudId + "/" + item.clusterId + "/" + item.workloadId; }
    function freshness(item) { return Math.max(0, ((Date.now() - Date.parse(item.lastSeenAt)) / 1000)).toFixed(1) + "s ago"; }
    setInterval(render, 1000);
    connect(); loadSnapshot(); loadNotifications();
  </script>
</body>
</html>`;

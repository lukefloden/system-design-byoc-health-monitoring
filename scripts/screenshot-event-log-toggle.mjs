import { chromium } from "playwright";
import { createServer } from "node:http";
import { readFileSync, mkdirSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const root = join(dirname(fileURLToPath(import.meta.url)), "..");
const source = readFileSync(join(root, "apps/web/src/index.ts"), "utf8");
const match = source.match(/const dashboardHtml = String\.raw`([\s\S]*?)`;/);
if (!match) throw new Error("Could not extract dashboard HTML");

const html = match[1].replace("${staleThresholdMs}", "4500");
const outDir = process.env.SCREENSHOT_DIR ?? "/opt/cursor/artifacts/screenshots";
mkdirSync(outDir, { recursive: true });

const server = createServer((_req, res) => {
  res.writeHead(200, { "content-type": "text/html; charset=utf-8" });
  res.end(html);
});

await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
const port = server.address().port;

const browser = await chromium.launch();
const page = await browser.newPage({ viewport: { width: 1600, height: 980 } });

await page.addInitScript(() => {
  globalThis.fetch = async (input) => {
    const url = String(input);
    if (url.includes("/api/fleet?")) {
      return {
        ok: true,
        json: async () => ({
          tenantId: "tenant-a",
          serverTime: new Date().toISOString(),
          workloads: [
            {
              tenantId: "tenant-a",
              cloudId: "aws",
              clusterId: "aws-cluster-1",
              workloadId: "checkout",
              state: "healthy",
              reason: "Healthy - 3 of 3 instances are serving traffic",
              version: 10,
              sequence: 5,
              observedAt: new Date().toISOString(),
              evaluatedAt: new Date().toISOString(),
              lastSeenAt: new Date().toISOString(),
            },
            {
              tenantId: "tenant-a",
              cloudId: "aws",
              clusterId: "aws-cluster-1",
              workloadId: "api",
              state: "degraded",
              reason: "Degraded - only 2 of 3 instances are ready",
              version: 14,
              sequence: 7,
              observedAt: new Date().toISOString(),
              evaluatedAt: new Date().toISOString(),
              lastSeenAt: new Date().toISOString(),
            },
          ],
        }),
      };
    }
    if (url.includes("/api/simulator/control")) {
      return { ok: true, json: async () => ({ enabled: false }) };
    }
    return { ok: false, json: async () => ({}) };
  };

  globalThis.EventSource = class MockEventSource {
    addEventListener(type, handler) {
      if (type === "connected") queueMicrotask(() => handler({ data: "{}" }));
    }
    close() {}
  };
});

await page.goto(`http://127.0.0.1:${port}/`, { waitUntil: "networkidle" });

await page.evaluate(() => {
  changeEvents.length = 0;
  rawEvents.length = 0;

  const heartbeat = (workloadId, state, reason, version) =>
    addEvent({
      state,
      cloudId: "aws",
      clusterId: "aws-cluster-1",
      workloadId,
      version,
      reason,
      isChange: false,
    });

  addEvent({
    state: "degraded",
    fromState: "healthy",
    cloudId: "aws",
    clusterId: "aws-cluster-1",
    workloadId: "checkout",
    version: 11,
    reason: "Degraded - only 2 of 3 instances are ready",
    isChange: true,
  });
  addEvent({
    state: "down",
    fromState: "degraded",
    cloudId: "aws",
    clusterId: "aws-cluster-1",
    workloadId: "checkout",
    version: 12,
    reason: "Down - no instances are ready",
    isChange: true,
  });
  addEvent({
    state: "healthy",
    fromState: "down",
    cloudId: "aws",
    clusterId: "aws-cluster-1",
    workloadId: "checkout",
    version: 13,
    reason: "Healthy - 3 of 3 instances are serving traffic",
    isChange: true,
  });

  for (let i = 0; i < 8; i++) heartbeat("checkout", "healthy", "Healthy - 3 of 3 instances are serving traffic", 14 + i);
  for (let i = 0; i < 6; i++) heartbeat("api", "degraded", "Degraded - only 2 of 3 instances are ready", 20 + i);

  addEvent({
    state: "healthy",
    fromState: "degraded",
    cloudId: "aws",
    clusterId: "aws-cluster-1",
    workloadId: "api",
    version: 30,
    reason: "Healthy - 3 of 3 instances are serving traffic",
    isChange: true,
  });

  render();
});

const panel = page.locator(".workspace .panel").last();
const changesPath = join(outDir, "event-stream-changes.png");
await panel.screenshot({ path: changesPath });

const simulationPath = join(outDir, "simulation-toggle.png");
await page.locator("#simulationCta").screenshot({ path: simulationPath });

await page.locator("#logModeRaw").click();
await page.waitForTimeout(150);

const rawPath = join(outDir, "event-stream-raw.png");
await panel.screenshot({ path: rawPath });

const rawCount = await page.locator(".log-line").count();

await browser.close();
server.close();

console.log(JSON.stringify({ changesPath, rawPath, simulationPath, rawCount }));

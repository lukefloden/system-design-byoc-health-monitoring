import { afterEach, describe, expect, test } from "bun:test";
import { chmod, mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";

const tempDirs: string[] = [];

afterEach(async () => {
  await Promise.all(tempDirs.splice(0).map((dir) => rm(dir, { recursive: true, force: true })));
});

describe("railway resume", () => {
  test("scales services to one and redeploys app services", async () => {
    const tempDir = await mkdtemp(join(tmpdir(), "byoc-railway-resume-"));
    tempDirs.push(tempDir);
    const binDir = join(tempDir, "bin");
    await mkdir(binDir);
    const scaleLogPath = join(tempDir, "scale.log");
    const redeployLogPath = join(tempDir, "redeploy.log");

    await writeExecutable(
      join(binDir, "railway"),
      String.raw`#!/usr/bin/env bash
set -euo pipefail
if [[ "$1" == "service" && "$2" == "list" ]]; then
  printf '[{"name":"postgres","status":"SUCCESS","deploymentStopped":false},{"name":"kafka","status":"SUCCESS","deploymentStopped":false},{"name":"gateway","status":"SUCCESS","deploymentStopped":false},{"name":"evaluator","status":"SUCCESS","deploymentStopped":false},{"name":"materializer","status":"SUCCESS","deploymentStopped":false},{"name":"simulator","status":"SUCCESS","deploymentStopped":false},{"name":"notification-policy","status":"SUCCESS","deploymentStopped":false},{"name":"notification-worker","status":"SUCCESS","deploymentStopped":false},{"name":"web","status":"SUCCESS","deploymentStopped":false}]\n'
  exit 0
fi
if [[ "$1" == "scale" ]]; then
  service=""
  replicas=""
  while [[ $# -gt 0 ]]; do
    if [[ "$1" == "--service" ]]; then
      service="$2"
      shift 2
      continue
    fi
    if [[ "$1" == us-east4-eqdc4a=* ]]; then
      replicas=$(printf '%s' "$1" | cut -d= -f2)
    fi
    shift
  done
  printf '%s=%s\n' "$service" "$replicas" >> "__SCALE_LOG_PATH__"
  exit 0
fi
if [[ "$1" == "redeploy" ]]; then
  service=""
  while [[ $# -gt 0 ]]; do
    if [[ "$1" == "--service" ]]; then
      service="$2"
      shift 2
      continue
    fi
    shift
  done
  printf '%s\n' "$service" >> "__REDEPLOY_LOG_PATH__"
  exit 0
fi
exit 2
`.replace("__SCALE_LOG_PATH__", "${RAILWAY_FAKE_SCALE_LOG:?}").replace("__REDEPLOY_LOG_PATH__", "${RAILWAY_FAKE_REDEPLOY_LOG:?}"),
    );

    await writeExecutable(
      join(binDir, "jq"),
      String.raw`#!/usr/bin/env bun
const input = await new Response(Bun.stdin).text();
const data = JSON.parse(input);
const args = process.argv.slice(2);
const query = args.join(" ");
if (query.includes(".[] | select(.name ==") && query.includes(".status")) {
  const name = args.find((a) => data.some((s: any) => s.name === a)) ?? "";
  const service = data.find((s: any) => s.name === name);
  console.log(service?.status ?? "");
} else if (query.includes(".[] | select(.name ==") && query.includes(".deploymentStopped")) {
  const name = args.find((a) => data.some((s: any) => s.name === a)) ?? "";
  const service = data.find((s: any) => s.name === name);
  console.log(service?.deploymentStopped ?? "");
} else {
  for (const s of data) console.log(s.name);
}
`,
    );

    const result = Bun.spawnSync(["bash", "scripts/railway-resume.sh"], {
      cwd: process.cwd(),
      env: {
        ...process.env,
        PATH: `${binDir}:${process.env.PATH ?? ""}`,
        RAILWAY_FAKE_SCALE_LOG: scaleLogPath,
        RAILWAY_FAKE_REDEPLOY_LOG: redeployLogPath,
        RAILWAY_DEMO_PROJECT_ID: "test-project",
        RAILWAY_RESUME_INFRA_DELAY_SECONDS: "0",
      },
      stdout: "pipe",
      stderr: "pipe",
    });

    expect(result.exitCode).toBe(0);
    await expect(readFile(scaleLogPath, "utf8")).resolves.toBe(
      [
        "postgres=1",
        "kafka=1",
        "gateway=1",
        "evaluator=1",
        "materializer=1",
        "simulator=1",
        "notification-policy=1",
        "notification-worker=1",
        "web=1",
        "",
      ].join("\n"),
    );
    await expect(readFile(redeployLogPath, "utf8")).resolves.toBe(
      [
        "postgres",
        "kafka",
        "gateway",
        "evaluator",
        "materializer",
        "simulator",
        "notification-policy",
        "notification-worker",
        "web",
        "",
      ].join("\n"),
    );
  });

  test("does not explicitly redeploy when scale already starts a redeploy", async () => {
    const tempDir = await mkdtemp(join(tmpdir(), "byoc-railway-resume-"));
    tempDirs.push(tempDir);
    const binDir = join(tempDir, "bin");
    await mkdir(binDir);
    const scaleLogPath = join(tempDir, "scale.log");
    const redeployLogPath = join(tempDir, "redeploy.log");

    await writeExecutable(
      join(binDir, "railway"),
      String.raw`#!/usr/bin/env bash
set -euo pipefail
if [[ "$1" == "service" && "$2" == "list" ]]; then
  printf '[{"name":"gateway","status":"SUCCESS","deploymentStopped":false}]\n'
  exit 0
fi
if [[ "$1" == "scale" ]]; then
  service=""
  while [[ $# -gt 0 ]]; do
    if [[ "$1" == "--service" ]]; then
      service="$2"
      shift 2
      continue
    fi
    shift
  done
  printf '%s\n' "$service" >> "__SCALE_LOG_PATH__"
  printf 'Redeploy started\n'
  exit 0
fi
if [[ "$1" == "redeploy" ]]; then
  printf 'unexpected redeploy\n' >> "__REDEPLOY_LOG_PATH__"
  exit 2
fi
exit 2
`.replace("__SCALE_LOG_PATH__", "${RAILWAY_FAKE_SCALE_LOG:?}").replace("__REDEPLOY_LOG_PATH__", "${RAILWAY_FAKE_REDEPLOY_LOG:?}"),
    );

    await writeJqShim(binDir);

    const result = Bun.spawnSync(["bash", "scripts/railway-resume.sh"], {
      cwd: process.cwd(),
      env: {
        ...process.env,
        PATH: `${binDir}:${process.env.PATH ?? ""}`,
        RAILWAY_FAKE_SCALE_LOG: scaleLogPath,
        RAILWAY_FAKE_REDEPLOY_LOG: redeployLogPath,
        RAILWAY_DEMO_PROJECT_ID: "test-project",
        RAILWAY_RESUME_INFRA_DELAY_SECONDS: "0",
      },
      stdout: "pipe",
      stderr: "pipe",
    });

    expect(result.exitCode).toBe(0);
    await expect(readFile(scaleLogPath, "utf8")).resolves.toBe(["gateway", ""].join("\n"));
    await expect(readFile(redeployLogPath, "utf8")).rejects.toThrow();
  });

  test("does not wait forever when infra status is null", async () => {
    const tempDir = await mkdtemp(join(tmpdir(), "byoc-railway-resume-"));
    tempDirs.push(tempDir);
    const binDir = join(tempDir, "bin");
    await mkdir(binDir);
    const scaleLogPath = join(tempDir, "scale.log");
    const redeployLogPath = join(tempDir, "redeploy.log");

    await writeExecutable(
      join(binDir, "railway"),
      String.raw`#!/usr/bin/env bash
set -euo pipefail
if [[ "$1" == "service" && "$2" == "list" ]]; then
  printf '[{"name":"postgres","status":null},{"name":"kafka","status":"SUCCESS"},{"name":"gateway","status":"SUCCESS"}]\n'
  exit 0
fi
if [[ "$1" == "scale" ]]; then
  service=""
  while [[ $# -gt 0 ]]; do
    if [[ "$1" == "--service" ]]; then
      service="$2"
      shift 2
      continue
    fi
    shift
  done
  printf '%s\n' "$service" >> "__SCALE_LOG_PATH__"
  printf 'Redeploy started\n'
  exit 0
fi
if [[ "$1" == "redeploy" ]]; then
  service=""
  while [[ $# -gt 0 ]]; do
    if [[ "$1" == "--service" ]]; then
      service="$2"
      shift 2
      continue
    fi
    shift
  done
  printf '%s\n' "$service" >> "__REDEPLOY_LOG_PATH__"
  exit 0
fi
exit 2
`.replace("__SCALE_LOG_PATH__", "${RAILWAY_FAKE_SCALE_LOG:?}").replace("__REDEPLOY_LOG_PATH__", "${RAILWAY_FAKE_REDEPLOY_LOG:?}"),
    );

    await writeJqShim(binDir);

    const result = Bun.spawnSync(["bash", "scripts/railway-resume.sh"], {
      cwd: process.cwd(),
      env: {
        ...process.env,
        PATH: `${binDir}:${process.env.PATH ?? ""}`,
        RAILWAY_FAKE_SCALE_LOG: scaleLogPath,
        RAILWAY_FAKE_REDEPLOY_LOG: redeployLogPath,
        RAILWAY_DEMO_PROJECT_ID: "test-project",
        RAILWAY_RESUME_INFRA_DELAY_SECONDS: "0",
      },
      stdout: "pipe",
      stderr: "pipe",
    });

    expect(result.exitCode).toBe(0);
    await expect(readFile(scaleLogPath, "utf8")).resolves.toBe(["postgres", "kafka", "gateway", ""].join("\n"));
  });
});

async function writeExecutable(path: string, content: string) {
  await writeFile(path, content);
  await chmod(path, 0o755);
}

async function writeJqShim(binDir: string) {
  await writeExecutable(
    join(binDir, "jq"),
    String.raw`#!/usr/bin/env bun
const input = await new Response(Bun.stdin).text();
const data = JSON.parse(input);
const args = process.argv.slice(2);
const query = args.join(" ");
if (query.includes(".[] | select(.name ==") && query.includes(".status")) {
  const name = args.find((a) => data.some((s: any) => s.name === a)) ?? "";
  const service = data.find((s: any) => s.name === name);
  console.log(service?.status ?? "");
} else if (query.includes(".[] | select(.name ==") && query.includes(".deploymentStopped")) {
  const name = args.find((a) => data.some((s: any) => s.name === a)) ?? "";
  const service = data.find((s: any) => s.name === name);
  console.log(service?.deploymentStopped ?? "");
} else {
  for (const s of data) console.log(s.name);
}
`,
  );
}

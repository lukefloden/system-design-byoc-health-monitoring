import { afterEach, describe, expect, test } from "bun:test";
import { chmod, mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";

const tempDirs: string[] = [];

afterEach(async () => {
  await Promise.all(tempDirs.splice(0).map((dir) => rm(dir, { recursive: true, force: true })));
});

describe("railway pause", () => {
  test("scales app services to zero before shared infrastructure", async () => {
    const tempDir = await mkdtemp(join(tmpdir(), "byoc-railway-pause-"));
    tempDirs.push(tempDir);
    const binDir = join(tempDir, "bin");
    await mkdir(binDir);
    const logPath = join(tempDir, "scale.log");

    await writeExecutable(
      join(binDir, "railway"),
      String.raw`#!/usr/bin/env bash
set -euo pipefail
if [[ "$1" == "service" && "$2" == "list" ]]; then
  printf '[{"name":"postgres"},{"name":"kafka"},{"name":"gateway"},{"name":"evaluator"},{"name":"materializer"},{"name":"simulator"},{"name":"notification-policy"},{"name":"notification-worker"},{"name":"web"},{"name":"analytics"}]\n'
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
  printf '%s=%s\n' "$service" "$replicas" >> "__LOG_PATH__"
  exit 0
fi
exit 2
`.replace("__LOG_PATH__", "${RAILWAY_FAKE_SCALE_LOG:?}"),
    );

    await writeExecutable(
      join(binDir, "jq"),
      String.raw`#!/usr/bin/env bash
while IFS= read -r _; do :; done
printf '%s\n' postgres kafka gateway evaluator materializer simulator notification-policy notification-worker web analytics
`,
    );

    const result = Bun.spawnSync(["bash", "scripts/railway-pause.sh"], {
      cwd: process.cwd(),
      env: {
        ...process.env,
        PATH: `${binDir}:${process.env.PATH ?? ""}`,
        RAILWAY_FAKE_SCALE_LOG: logPath,
        RAILWAY_DEMO_PROJECT_ID: "test-project",
      },
      stdout: "pipe",
      stderr: "pipe",
    });

    expect(result.exitCode).toBe(0);
    await expect(readFile(logPath, "utf8")).resolves.toBe(
      [
        "web=0",
        "simulator=0",
        "notification-worker=0",
        "notification-policy=0",
        "materializer=0",
        "evaluator=0",
        "gateway=0",
        "analytics=0",
        "kafka=0",
        "postgres=0",
        "",
      ].join("\n"),
    );
  });
});

async function writeExecutable(path: string, content: string) {
  await writeFile(path, content);
  await chmod(path, 0o755);
}

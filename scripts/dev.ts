export {};

const commands: Array<[string, string[]]> = [
  ["gateway", ["bun", "run", "apps/gateway/src/index.ts"]],
  ["evaluator", ["bun", "run", "apps/evaluator/src/index.ts"]],
  ["materializer", ["bun", "run", "apps/materializer/src/index.ts"]],
  ["web", ["bun", "run", "apps/web/src/index.ts"]],
  ["notification-policy", ["bun", "run", "apps/notification-policy/src/index.ts"]],
  ["notification-worker", ["bun", "run", "apps/notification-worker/src/index.ts"]],
  ["simulator", ["bun", "run", "apps/simulator/src/index.ts"]],
];

const children = commands.map(([name, command]) => {
  const child = Bun.spawn(command, { stdout: "pipe", stderr: "pipe", env: process.env });
  stream(name, child.stdout);
  stream(name, child.stderr);
  return child;
});

process.on("SIGINT", () => {
  for (const child of children) child.kill();
  process.exit(0);
});

await Promise.all(children.map((child) => child.exited));

async function stream(name: string, readable: ReadableStream<Uint8Array>) {
  const decoder = new TextDecoder();
  const reader = readable.getReader();
  while (true) {
    const { value, done } = await reader.read();
    if (done) break;
    const chunk = value;
    for (const line of decoder.decode(chunk).split("\n")) {
      if (line.trim()) console.log(`[${name}] ${line}`);
    }
  }
}

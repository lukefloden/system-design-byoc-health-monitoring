import { createStaleEvent, workloadHealthEvaluatedSchema, workloadKey } from "@byoc/contracts";
import { findStaleCandidates, migrate, upsertCurrentHealth } from "@byoc/database";
import { createConsumer, createProducer, parseMessage, topics } from "@byoc/kafka";

await migrate();

const groupId = process.env.MATERIALIZER_GROUP_ID ?? "health-materializers";
const staleThresholdMs = Number(process.env.STALE_THRESHOLD_MS ?? 4_500);
const consumer = await createConsumer("materializer", groupId, topics.health);
const producer = await createProducer("stale-worker");

await consumer.run({
  eachMessage: async (payload) => {
    const event = workloadHealthEvaluatedSchema.parse(parseMessage(payload));
    const applied = await upsertCurrentHealth(event);
    console.log(applied ? "materialized" : "ignored stale version", workloadKey(event), event.state, `v${event.version}`);
  },
});

setInterval(async () => {
  const candidates = await findStaleCandidates(staleThresholdMs);
  if (candidates.length === 0) return;

  await producer.send({
    topic: topics.health,
    messages: candidates.map((candidate) => {
      const event = createStaleEvent(candidate);
      return { key: workloadKey(event), value: JSON.stringify(event) };
    }),
  });
}, 1_000);

console.log(`materializer consuming ${topics.health} as ${groupId}`);

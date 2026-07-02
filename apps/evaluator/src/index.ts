import { evaluateObservation, gatewayObservationSchema, workloadKey } from "@byoc/contracts";
import { createConsumer, createProducer, parseMessage, topics } from "@byoc/kafka";

const groupId = process.env.EVALUATOR_GROUP_ID ?? "health-evaluators";
const consumer = await createConsumer("evaluator", groupId, topics.raw);
const producer = await createProducer("evaluator");

await consumer.run({
  eachMessage: async (payload) => {
    const observation = gatewayObservationSchema.parse(parseMessage(payload));
    const evaluated = evaluateObservation(observation);
    await producer.send({
      topic: topics.health,
      messages: [{ key: workloadKey(evaluated), value: JSON.stringify(evaluated) }],
    });
    console.log("evaluated", workloadKey(evaluated), evaluated.state, `v${evaluated.version}`);
  },
});

console.log(`evaluator consuming ${topics.raw} as ${groupId}`);

import { ConfigResourceTypes } from "kafkajs";
import { getKafka, topicConfigEntries, topics } from "@byoc/kafka";

const kafka = getKafka("topic-setup");
const admin = kafka.admin();
await admin.connect();

const partitionCount = Number(process.env.KAFKA_PARTITIONS ?? 12);
const existing = await admin.listTopics();
const topicNames = [topics.raw, topics.health, topics.notificationJobs];
const missing = topicNames.filter((topic) => !existing.includes(topic));

if (missing.length > 0) {
  await admin.createTopics({
    waitForLeaders: true,
    topics: missing.map((topic) => ({ topic, numPartitions: partitionCount, replicationFactor: 1, configEntries: topicConfigEntries })),
  });
}

await admin.alterConfigs({
  validateOnly: false,
  resources: topicNames.map((topic) => ({
    type: ConfigResourceTypes.TOPIC,
    name: topic,
    configEntries: topicConfigEntries,
  })),
});

console.log(`topics ready: ${topicNames.join(", ")} (${partitionCount} partitions for new topics, retention configured)`);
await admin.disconnect();

import { ConfigResourceTypes, Kafka, logLevel, type Consumer, type EachMessagePayload, type Producer } from "kafkajs";

export const topics = {
  raw: process.env.RAW_TOPIC ?? "raw-health-observations",
  health: process.env.HEALTH_TOPIC ?? "workload-health",
  notificationJobs: process.env.NOTIFICATION_JOBS_TOPIC ?? "notification-jobs",
};

export const topicConfigEntries = [
  { name: "cleanup.policy", value: "delete" },
  { name: "retention.ms", value: process.env.KAFKA_RETENTION_MS ?? "7200000" },
  { name: "retention.bytes", value: process.env.KAFKA_RETENTION_BYTES ?? "8388608" },
  { name: "segment.ms", value: process.env.KAFKA_SEGMENT_MS ?? "300000" },
  { name: "segment.bytes", value: process.env.KAFKA_SEGMENT_BYTES ?? "4194304" },
];

export function getKafka(clientId: string) {
  const brokers = (process.env.KAFKA_BROKERS ?? "localhost:19092").split(",").map((broker) => broker.trim());

  const config: ConstructorParameters<typeof Kafka>[0] = {
    brokers,
    clientId,
    logLevel: logLevel.WARN,
  };

  if (process.env.KAFKA_SASL_MECHANISM && process.env.KAFKA_USERNAME && process.env.KAFKA_PASSWORD) {
    config.ssl = true;
    const mechanism = process.env.KAFKA_SASL_MECHANISM;
    if (mechanism === "plain") {
      config.sasl = { mechanism: "plain", username: process.env.KAFKA_USERNAME, password: process.env.KAFKA_PASSWORD };
    } else if (mechanism === "scram-sha-256") {
      config.sasl = { mechanism: "scram-sha-256", username: process.env.KAFKA_USERNAME, password: process.env.KAFKA_PASSWORD };
    } else if (mechanism === "scram-sha-512") {
      config.sasl = { mechanism: "scram-sha-512", username: process.env.KAFKA_USERNAME, password: process.env.KAFKA_PASSWORD };
    } else {
      throw new Error(`Unsupported KAFKA_SASL_MECHANISM: ${mechanism}`);
    }
  }

  return new Kafka(config);
}

export async function createProducer(clientId: string): Promise<Producer> {
  const kafka = getKafka(clientId);
  await ensureTopics(kafka);
  const producer = kafka.producer({ allowAutoTopicCreation: false });
  await producer.connect();
  return producer;
}

export async function createConsumer(
  clientId: string,
  groupId: string,
  topic: string,
  options: { fromBeginning?: boolean } = {},
): Promise<Consumer> {
  const kafka = getKafka(clientId);
  await ensureTopics(kafka);
  const consumer = kafka.consumer({ groupId, allowAutoTopicCreation: false });
  await consumer.connect();
  await consumer.subscribe({ topic, fromBeginning: options.fromBeginning ?? true });
  consumer.on(consumer.events.GROUP_JOIN, (event) => {
    console.log(`${clientId} joined group`, JSON.stringify(event.payload.memberAssignment));
  });
  return consumer;
}

async function ensureTopics(kafka: Kafka) {
  const admin = kafka.admin();
  const partitionCount = Number(process.env.KAFKA_PARTITIONS ?? 3);
  await admin.connect();
  try {
    const existing = await admin.listTopics();
    const missing = [topics.raw, topics.health, topics.notificationJobs].filter((topic) => !existing.includes(topic));
    if (missing.length > 0) {
      await admin.createTopics({
        waitForLeaders: true,
        topics: missing.map((topic) => ({ topic, numPartitions: partitionCount, replicationFactor: 1, configEntries: topicConfigEntries })),
      });
    }
    await admin.alterConfigs({
      validateOnly: false,
      resources: [topics.raw, topics.health, topics.notificationJobs].map((topic) => ({
        type: ConfigResourceTypes.TOPIC,
        name: topic,
        configEntries: topicConfigEntries,
      })),
    });
  } finally {
    await admin.disconnect();
  }
}

export function parseMessage<T>(payload: EachMessagePayload): T {
  const value = payload.message.value?.toString();
  if (!value) throw new Error(`Kafka message on ${payload.topic} had empty value`);
  return JSON.parse(value) as T;
}

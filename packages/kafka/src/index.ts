import { Kafka, logLevel, type Consumer, type EachMessagePayload, type Producer } from "kafkajs";

export const topics = {
  raw: process.env.RAW_TOPIC ?? "raw-health-observations",
  health: process.env.HEALTH_TOPIC ?? "workload-health",
  notificationJobs: process.env.NOTIFICATION_JOBS_TOPIC ?? "notification-jobs",
};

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
    if (mechanism === "plain") config.sasl = { mechanism: "plain", username: process.env.KAFKA_USERNAME, password: process.env.KAFKA_PASSWORD };
    if (mechanism === "scram-sha-256") config.sasl = { mechanism: "scram-sha-256", username: process.env.KAFKA_USERNAME, password: process.env.KAFKA_PASSWORD };
    if (mechanism === "scram-sha-512") config.sasl = { mechanism: "scram-sha-512", username: process.env.KAFKA_USERNAME, password: process.env.KAFKA_PASSWORD };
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

export async function createConsumer(clientId: string, groupId: string, topic: string): Promise<Consumer> {
  const kafka = getKafka(clientId);
  await ensureTopics(kafka);
  const consumer = kafka.consumer({ groupId, allowAutoTopicCreation: false });
  await consumer.connect();
  await consumer.subscribe({ topic, fromBeginning: true });
  consumer.on(consumer.events.GROUP_JOIN, (event) => {
    console.log(`${clientId} joined group`, JSON.stringify(event.payload.memberAssignment));
  });
  return consumer;
}

async function ensureTopics(kafka: Kafka) {
  const admin = kafka.admin();
  const partitionCount = Number(process.env.KAFKA_PARTITIONS ?? 12);
  await admin.connect();
  try {
    const existing = await admin.listTopics();
    const missing = [topics.raw, topics.health, topics.notificationJobs].filter((topic) => !existing.includes(topic));
    if (missing.length > 0) {
      await admin.createTopics({
        waitForLeaders: true,
        topics: missing.map((topic) => ({ topic, numPartitions: partitionCount, replicationFactor: 1 })),
      });
    }
  } finally {
    await admin.disconnect();
  }
}

export function parseMessage<T>(payload: EachMessagePayload): T {
  const value = payload.message.value?.toString();
  if (!value) throw new Error(`Kafka message on ${payload.topic} had empty value`);
  return JSON.parse(value) as T;
}

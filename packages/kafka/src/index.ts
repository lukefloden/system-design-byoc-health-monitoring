import { Kafka, logLevel, type Consumer, type EachMessagePayload, type Producer } from "kafkajs";

export const topics = {
  raw: process.env.RAW_TOPIC ?? "raw-health-observations",
  health: process.env.HEALTH_TOPIC ?? "workload-health",
  notificationJobs: process.env.NOTIFICATION_JOBS_TOPIC ?? "notification-jobs",
};

export function getKafka(clientId: string) {
  const brokers = (process.env.KAFKA_BROKERS ?? "localhost:19092").split(",").map((broker) => broker.trim());

  return new Kafka({
    brokers,
    clientId,
    logLevel: logLevel.WARN,
  });
}

export async function createProducer(clientId: string): Promise<Producer> {
  const producer = getKafka(clientId).producer({ allowAutoTopicCreation: false });
  await producer.connect();
  return producer;
}

export async function createConsumer(clientId: string, groupId: string, topic: string): Promise<Consumer> {
  const consumer = getKafka(clientId).consumer({ groupId, allowAutoTopicCreation: false });
  await consumer.connect();
  await consumer.subscribe({ topic, fromBeginning: true });
  consumer.on(consumer.events.GROUP_JOIN, (event) => {
    console.log(`${clientId} joined group`, JSON.stringify(event.payload.memberAssignment));
  });
  return consumer;
}

export function parseMessage<T>(payload: EachMessagePayload): T {
  const value = payload.message.value?.toString();
  if (!value) throw new Error(`Kafka message on ${payload.topic} had empty value`);
  return JSON.parse(value) as T;
}

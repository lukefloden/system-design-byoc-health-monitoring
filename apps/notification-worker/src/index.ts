import { notificationJobSchema } from "@byoc/contracts";
import { migrate, recordDelivery } from "@byoc/database";
import { createConsumer, parseMessage, topics } from "@byoc/kafka";

await migrate();

const groupId = process.env.NOTIFICATION_WORKER_GROUP_ID ?? "notification-worker";
const consumer = await createConsumer("notification-worker", groupId, topics.notificationJobs);

await consumer.run({
  eachMessage: async (payload) => {
    const job = notificationJobSchema.parse(parseMessage(payload));
    await recordDelivery(job, "delivered");
    console.log("fake notification delivered", job.jobId);
  },
});

console.log(`notification worker consuming ${topics.notificationJobs} as ${groupId}`);

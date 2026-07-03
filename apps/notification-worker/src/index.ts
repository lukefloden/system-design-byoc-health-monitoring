import { notificationDispatchedSchema, notificationJobSchema, type NotificationDispatched } from "@byoc/contracts";
import { migrate, recordDelivery } from "@byoc/database";
import { createConsumer, parseMessage, topics } from "@byoc/kafka";

await migrate();

const centerUrl = process.env.NOTIFICATION_CENTER_URL ?? "http://localhost:3000/api/internal/notification-dispatched";
const groupId = process.env.NOTIFICATION_WORKER_GROUP_ID ?? "notification-worker";
const consumer = await createConsumer("notification-worker", groupId, topics.notificationJobs);

await consumer.run({
  eachMessage: async (payload) => {
    const job = notificationJobSchema.parse(parseMessage(payload));
    await recordDelivery(job, "delivered");
    const dispatch = notificationDispatchedSchema.parse({
      ...job,
      deliveredAt: new Date().toISOString(),
      status: "delivered",
    });
    await notifyCenter(dispatch);
    console.log("notification dispatched", job.destination.type, job.destination.target, job.jobId);
  },
});

console.log(`notification worker consuming ${topics.notificationJobs} as ${groupId}`);

async function notifyCenter(dispatch: NotificationDispatched) {
  try {
    const response = await fetch(centerUrl, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify(dispatch),
    });
    if (!response.ok) console.warn("notification center rejected dispatch", response.status, await response.text());
  } catch (error) {
    console.warn("notification center unreachable", error instanceof Error ? error.message : error);
  }
}

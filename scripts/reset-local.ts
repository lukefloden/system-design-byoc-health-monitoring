import { resetDatabase, pool } from "@byoc/database";
import { getKafka, topics } from "@byoc/kafka";

await resetDatabase();

const admin = getKafka("reset-local").admin();
await admin.connect();
const existing = await admin.listTopics();
const toDelete = [topics.raw, topics.health, topics.notificationJobs].filter((topic) => existing.includes(topic));
if (toDelete.length > 0) await admin.deleteTopics({ topics: toDelete });
await admin.disconnect();
await pool.end();

console.log("local database and topics reset; run bun run topics:create next");

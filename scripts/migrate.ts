import { migrate, pool } from "@byoc/database";

await migrate();
await pool.end();
console.log("database migrated");

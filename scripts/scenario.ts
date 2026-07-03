export {};

const scenario = process.argv[2] ?? "healthy";
const tenantId = process.argv[3] ?? "tenant-a";
const webUrl = process.env.WEB_URL ?? "http://localhost:3000";

const response = await fetch(`${webUrl}/api/simulator/scenarios/${scenario}`, {
  method: "POST",
  headers: { "content-type": "application/json" },
  body: JSON.stringify({ tenantId }),
});

console.log(await response.text());
if (!response.ok) process.exit(1);

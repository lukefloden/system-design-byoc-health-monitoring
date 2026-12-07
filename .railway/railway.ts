import { defineRailway, github, group, image, postgres, project, service, volume } from "railway/iac";

const rootFiles = ["package.json", "bun.lock", "tsconfig.json"];
const githubRepository = process.env.RAILWAY_GITHUB_REPO ?? "lukefloden/system-design-byoc-health-monitoring";

export default defineRailway(() => {
  const db = postgres("postgres", { region: "us-east4-eqdc4a" });
  const kafkaData = volume("kafka-data", { region: "us-east4-eqdc4a", sizeMB: 2048 });

  const kafka = service("kafka", {
    source: image("apache/kafka:3.7.0"),
    start: "/etc/kafka/docker/run",
    env: {
      KAFKA_NODE_ID: "1",
      KAFKA_PROCESS_ROLES: "broker,controller",
      KAFKA_LISTENERS: "PLAINTEXT://:9092,CONTROLLER://:9093",
      KAFKA_ADVERTISED_LISTENERS: "PLAINTEXT://kafka.railway.internal:9092",
      KAFKA_CONTROLLER_LISTENER_NAMES: "CONTROLLER",
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT",
      KAFKA_CONTROLLER_QUORUM_VOTERS: "1@localhost:9093",
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: "1",
      KAFKA_OFFSETS_TOPIC_NUM_PARTITIONS: "3",
      KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false",
      KAFKA_NUM_PARTITIONS: "3",
      KAFKA_LOG_CLEANUP_POLICY: "delete",
      KAFKA_LOG_RETENTION_MS: "7200000",
      KAFKA_LOG_RETENTION_BYTES: "8388608",
      KAFKA_LOG_SEGMENT_MS: "300000",
      KAFKA_LOG_SEGMENT_BYTES: "4194304",
      KAFKA_LOG_RETENTION_CHECK_INTERVAL_MS: "60000",
      KAFKA_HEAP_OPTS: "-Xms128m -Xmx512m",
    },
    volumeMounts: {
      "/tmp/kraft-combined-logs": kafkaData,
    },
  });

  const commonEnv = {
    DATABASE_URL: db.env.DATABASE_URL,
    KAFKA_BROKERS: "kafka.railway.internal:9092",
    RAW_TOPIC: "raw-health-observations",
    HEALTH_TOPIC: "workload-health",
    NOTIFICATION_JOBS_TOPIC: "notification-jobs",
    KAFKA_PARTITIONS: "3",
    KAFKA_RETENTION_MS: "7200000",
    KAFKA_RETENTION_BYTES: "8388608",
    KAFKA_SEGMENT_MS: "300000",
    KAFKA_SEGMENT_BYTES: "4194304",
    TENANT_API_KEYS: "tenant-a:dev-key-a,tenant-b:dev-key-b,noisy:dev-key-noisy",
    STALE_THRESHOLD_MS: "4500",
    NOTIFICATION_COOLDOWN_MS: "30000",
  };

  const web = service("web", {
    source: github(githubRepository, { branch: "main" }),
    build: { watchPatterns: ["apps/web/**", "packages/contracts/**", "packages/database/**", "packages/kafka/**", ...rootFiles] },
    start: "bun run apps/web/src/index.ts",
    healthcheck: "/healthz",
    healthcheckTimeout: 120,
    env: {
      ...commonEnv,
      PORT: "3000",
      GATEWAY_URL: "http://gateway.railway.internal:3001",
      SIMULATOR_URL: "http://simulator.railway.internal:3002",
      REALTIME_GROUP_ID: "web-realtime",
      NOTIFICATION_REALTIME_GROUP_ID: "web-notifications",
    },
  });

  const gateway = service("gateway", {
    source: github(githubRepository, { branch: "main" }),
    build: { watchPatterns: ["apps/gateway/**", "packages/contracts/**", "packages/kafka/**", ...rootFiles] },
    start: "bun run apps/gateway/src/index.ts",
    healthcheck: "/healthz",
    healthcheckTimeout: 120,
    env: {
      ...commonEnv,
      PORT: "3001",
    },
  });

  const evaluator = service("evaluator", {
    source: github(githubRepository, { branch: "main" }),
    build: { watchPatterns: ["apps/evaluator/**", "packages/contracts/**", "packages/kafka/**", ...rootFiles] },
    start: "bun run apps/evaluator/src/index.ts",
    env: {
      ...commonEnv,
      EVALUATOR_GROUP_ID: "health-evaluators",
    },
  });

  const materializer = service("materializer", {
    source: github(githubRepository, { branch: "main" }),
    build: { watchPatterns: ["apps/materializer/**", "packages/contracts/**", "packages/database/**", "packages/kafka/**", ...rootFiles] },
    start: "bun run apps/materializer/src/index.ts",
    env: {
      ...commonEnv,
      MATERIALIZER_GROUP_ID: "health-materializers",
    },
  });

  const simulator = service("simulator", {
    source: github(githubRepository, { branch: "main" }),
    build: { watchPatterns: ["apps/simulator/**", "packages/contracts/**", "packages/database/**", ...rootFiles] },
    start: "bun run apps/simulator/src/index.ts",
    env: {
      ...commonEnv,
      GATEWAY_URL: "http://gateway.railway.internal:3001",
      SIMULATOR_ENABLED: "false",
      SIMULATOR_PORT: "3002",
      SIM_CLOUDS: "aws,gcp,azure",
      SIM_CLUSTERS: "2",
      SIM_HEARTBEAT_MS: "2000",
      SIM_TENANTS: "2",
    },
  });

  const notificationPolicy = service("notification-policy", {
    source: github(githubRepository, { branch: "main" }),
    build: { watchPatterns: ["apps/notification-policy/**", "packages/contracts/**", "packages/database/**", "packages/kafka/**", ...rootFiles] },
    start: "bun run apps/notification-policy/src/index.ts",
    env: {
      ...commonEnv,
      NOTIFICATION_POLICY_GROUP_ID: "notification-policy",
    },
  });

  const notificationWorker = service("notification-worker", {
    source: github(githubRepository, { branch: "main" }),
    build: { watchPatterns: ["apps/notification-worker/**", "packages/contracts/**", "packages/database/**", "packages/kafka/**", ...rootFiles] },
    start: "bun run apps/notification-worker/src/index.ts",
    env: {
      ...commonEnv,
      NOTIFICATION_WORKER_GROUP_ID: "notification-worker",
      NOTIFICATION_CENTER_URL: "http://web.railway.internal:3000/api/internal/notification-dispatched",
    },
  });

  const workers = group("Control plane workers", [gateway, evaluator, materializer, simulator, notificationPolicy, notificationWorker]);

  return project("fleet-health-control-plane", {
    resources: [db, kafka, kafkaData, workers, web],
  });
});

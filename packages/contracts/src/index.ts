import { z } from "zod";

export const healthStates = ["initializing", "healthy", "degraded", "down", "stale"] as const;
export type HealthState = (typeof healthStates)[number];

const boundedId = z.string().min(1).max(80).regex(/^[a-zA-Z0-9._:-]+$/);
const isoDate = z.string().datetime();

export const rawHealthObservationSchema = z.object({
  eventId: z.string().uuid(),
  tenantId: boundedId,
  cloudId: boundedId,
  clusterId: boundedId,
  workloadId: boundedId,
  sequence: z.number().int().nonnegative().safe(),
  observedAt: isoDate,
  sentAt: isoDate,
  desiredReplicas: z.number().int().min(0).max(10_000),
  readyReplicas: z.number().int().min(0).max(10_000),
  unavailableReplicas: z.number().int().min(0).max(10_000),
  restartCount: z.number().int().min(0).max(1_000_000),
  probeStatus: z.enum(["passing", "failing", "unknown"]),
  errorRate: z.number().min(0).max(1),
  p95LatencyMs: z.number().min(0).max(120_000),
});
export type RawHealthObservation = z.infer<typeof rawHealthObservationSchema>;

export const ingestMetadataSchema = z.object({
  receivedAt: isoDate,
  schemaVersion: z.literal(1),
});
export type IngestMetadata = z.infer<typeof ingestMetadataSchema>;

export const gatewayObservationSchema = rawHealthObservationSchema.extend({
  receivedAt: isoDate,
  schemaVersion: z.literal(1),
});
export type GatewayObservation = z.infer<typeof gatewayObservationSchema>;

export const workloadHealthEvaluatedSchema = z.object({
  eventId: z.string().uuid(),
  sourceEventId: z.string().uuid(),
  tenantId: boundedId,
  cloudId: boundedId,
  clusterId: boundedId,
  workloadId: boundedId,
  sequence: z.number().int().nonnegative().safe(),
  version: z.number().int().nonnegative().safe(),
  state: z.enum(healthStates),
  reasonCode: z.string().min(1).max(80),
  reason: z.string().min(1).max(240),
  observedAt: isoDate,
  evaluatedAt: isoDate,
  lastSeenAt: isoDate,
  gatewayReceivedAt: isoDate.optional(),
});
export type WorkloadHealthEvaluated = z.infer<typeof workloadHealthEvaluatedSchema>;

export const notificationJobSchema = z.object({
  jobId: z.string().min(1).max(180),
  tenantId: boundedId,
  cloudId: boundedId,
  clusterId: boundedId,
  workloadId: boundedId,
  healthVersion: z.number().int().nonnegative().safe(),
  transition: z.object({
    from: z.enum(healthStates),
    to: z.enum(healthStates),
  }),
  reason: z.string().min(1).max(240),
  destination: z.object({
    type: z.enum(["fake", "slack"]),
    target: z.string().min(1).max(240),
  }),
  createdAt: isoDate,
  attempt: z.number().int().nonnegative(),
});
export type NotificationJob = z.infer<typeof notificationJobSchema>;

export const notificationDispatchedSchema = notificationJobSchema.extend({
  deliveredAt: isoDate,
  status: z.enum(["delivered", "failed"]),
});
export type NotificationDispatched = z.infer<typeof notificationDispatchedSchema>;

export type HealthThresholds = {
  degradedErrorRate: number;
  downErrorRate: number;
  degradedP95LatencyMs: number;
  warningRestarts: number;
};

export const defaultHealthThresholds: HealthThresholds = {
  degradedErrorRate: 0.02,
  downErrorRate: 0.2,
  degradedP95LatencyMs: 1_000,
  warningRestarts: 5,
};

export function workloadKey(input: Pick<RawHealthObservation, "tenantId" | "cloudId" | "clusterId" | "workloadId">) {
  return `${input.tenantId}/${input.cloudId}/${input.clusterId}/${input.workloadId}`;
}

export function isMeaningfulTransition(from: HealthState, to: HealthState) {
  if (from === to) return false;
  if (from === "healthy" && to === "degraded") return true;
  if ((from === "healthy" || from === "degraded") && to === "down") return true;
  if (to === "stale" && from !== "initializing") return true;
  if ((from === "degraded" || from === "down" || from === "stale") && to === "healthy") return true;
  return false;
}

export function evaluateObservation(
  observation: GatewayObservation,
  thresholds: HealthThresholds = defaultHealthThresholds,
  evaluatedAt = new Date().toISOString(),
): WorkloadHealthEvaluated {
  const { state, reasonCode, reason } = classifyObservation(observation, thresholds);

  return {
    eventId: crypto.randomUUID(),
    sourceEventId: observation.eventId,
    tenantId: observation.tenantId,
    cloudId: observation.cloudId,
    clusterId: observation.clusterId,
    workloadId: observation.workloadId,
    sequence: observation.sequence,
    version: observation.sequence * 2,
    state,
    reasonCode,
    reason,
    observedAt: observation.observedAt,
    evaluatedAt,
    lastSeenAt: observation.observedAt,
    gatewayReceivedAt: observation.receivedAt,
  };
}

export function createStaleEvent(
  current: Pick<WorkloadHealthEvaluated, "tenantId" | "cloudId" | "clusterId" | "workloadId" | "sequence" | "version" | "observedAt" | "lastSeenAt">,
  now = new Date(),
): WorkloadHealthEvaluated {
  const seconds = Math.max(0, (now.getTime() - Date.parse(current.lastSeenAt)) / 1_000).toFixed(1);

  return {
    eventId: crypto.randomUUID(),
    sourceEventId: crypto.randomUUID(),
    tenantId: current.tenantId,
    cloudId: current.cloudId,
    clusterId: current.clusterId,
    workloadId: current.workloadId,
    sequence: current.sequence,
    version: current.version + 1,
    state: "stale",
    reasonCode: "freshness_deadline_missed",
    reason: `Stale - no report received for ${seconds} seconds`,
    observedAt: current.observedAt,
    evaluatedAt: now.toISOString(),
    lastSeenAt: current.lastSeenAt,
  };
}

function classifyObservation(
  observation: RawHealthObservation,
  thresholds: HealthThresholds,
): Pick<WorkloadHealthEvaluated, "state" | "reasonCode" | "reason"> {
  if (observation.desiredReplicas === 0) {
    return {
      state: "initializing",
      reasonCode: "no_desired_capacity",
      reason: "Initializing - no serving capacity expected yet",
    };
  }

  if (observation.readyReplicas === 0) {
    return {
      state: "down",
      reasonCode: "no_ready_replicas",
      reason: "Down - no instances are ready",
    };
  }

  if (observation.probeStatus === "failing" || observation.errorRate >= thresholds.downErrorRate) {
    return {
      state: "down",
      reasonCode: "traffic_failing",
      reason: "Down - health checks or traffic are failing",
    };
  }

  if (observation.readyReplicas < observation.desiredReplicas) {
    return {
      state: "degraded",
      reasonCode: "partial_capacity",
      reason: `Degraded - only ${observation.readyReplicas} of ${observation.desiredReplicas} instances are ready`,
    };
  }

  if (observation.probeStatus === "unknown") {
    return {
      state: "degraded",
      reasonCode: "probe_unknown",
      reason: "Degraded - health checks are not reporting clearly",
    };
  }

  if (observation.errorRate >= thresholds.degradedErrorRate) {
    return {
      state: "degraded",
      reasonCode: "elevated_error_rate",
      reason: `Degraded - error rate is ${(observation.errorRate * 100).toFixed(1)}%`,
    };
  }

  if (observation.p95LatencyMs >= thresholds.degradedP95LatencyMs) {
    return {
      state: "degraded",
      reasonCode: "elevated_latency",
      reason: `Degraded - p95 latency is ${Math.round(observation.p95LatencyMs)} ms`,
    };
  }

  if (observation.restartCount >= thresholds.warningRestarts) {
    return {
      state: "degraded",
      reasonCode: "restart_warning",
      reason: `Degraded - ${observation.restartCount} restarts observed`,
    };
  }

  return {
    state: "healthy",
    reasonCode: "serving",
    reason: `Healthy - ${observation.readyReplicas} of ${observation.desiredReplicas} instances are serving traffic`,
  };
}

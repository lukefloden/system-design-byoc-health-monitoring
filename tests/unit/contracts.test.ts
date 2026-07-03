import { describe, expect, test } from "bun:test";
import { createStaleEvent, evaluateObservation, rawHealthObservationSchema, workloadKey, type RawHealthObservation } from "@byoc/contracts";

describe("health evaluation", () => {
  test("classifies a serving workload as healthy", () => {
    const event = evaluateObservation(observation({ readyReplicas: 3, desiredReplicas: 3 }));
    expect(event.state).toBe("healthy");
    expect(event.reason).toContain("3 of 3");
  });

  test("classifies partial capacity as degraded", () => {
    const event = evaluateObservation(observation({ readyReplicas: 2, desiredReplicas: 3 }));
    expect(event.state).toBe("degraded");
    expect(event.reasonCode).toBe("partial_capacity");
  });

  test("classifies zero ready replicas as down", () => {
    const event = evaluateObservation(observation({ readyReplicas: 0, desiredReplicas: 3 }));
    expect(event.state).toBe("down");
    expect(event.reasonCode).toBe("no_ready_replicas");
  });

  test("creates stale events between sequence versions", () => {
    const healthy = evaluateObservation(observation({ sequence: 7 }));
    const stale = createStaleEvent(healthy, new Date(Date.parse(healthy.lastSeenAt) + 5_000));
    expect(stale.state).toBe("stale");
    expect(stale.version).toBe(healthy.version + 1);
    expect(evaluateObservation(observation({ sequence: 8 })).version).toBeGreaterThan(stale.version);
  });
});

describe("contracts", () => {
  test("rejects caller supplied invalid ids", () => {
    expect(() => rawHealthObservationSchema.parse(observation({ tenantId: "../tenant" }))).toThrow();
  });

  test("uses workload-keyed partition identity", () => {
    expect(workloadKey(observation({ tenantId: "t", cloudId: "aws", clusterId: "c", workloadId: "w" }))).toBe("t/aws/c/w");
  });
});

function observation(overrides: Partial<RawHealthObservation> = {}): RawHealthObservation & { receivedAt: string; schemaVersion: 1 } {
  const now = new Date().toISOString();
  return {
    eventId: crypto.randomUUID(),
    tenantId: "tenant-a",
    cloudId: "aws",
    clusterId: "cluster-1",
    workloadId: "checkout",
    sequence: 1,
    observedAt: now,
    sentAt: now,
    desiredReplicas: 3,
    readyReplicas: 3,
    unavailableReplicas: 0,
    restartCount: 0,
    probeStatus: "passing",
    errorRate: 0,
    p95LatencyMs: 120,
    receivedAt: now,
    schemaVersion: 1,
    ...overrides,
  };
}

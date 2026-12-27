import { expect, it } from "vitest";
import { JsonCodec } from "../../src/index.js";
import {
  claimOne,
  createAndClaim,
  eventually,
  eventId,
  expectSupportedOrKnownServerError,
  fenced,
  field,
  integrationClient,
  suffix,
  text,
} from "./live-support.js";

export function registerStoreFlowIntegrationTests(): void {
  it("covers Flow state-machine repair and index commands", async () => {
    const flow = await integrationClient({ codec: new JsonCodec() });
    const runId = suffix();
    const type = `ts-sdk-flow-${runId}`;
    const now = Date.now();

    try {
      const valueResponse = await flow.valuePut({ shared: true }, { partitionKey: `ts-sdk:value:${runId}`, ttlMs: 60_000 });
      const valueRef = field(valueResponse, "ref");
      if (valueRef == null) {
        throw new Error("FLOW.VALUE.PUT did not return a ref");
      }
      const sharedValueRef = text(valueRef);
      await expectSupportedOrKnownServerError(flow.valueMGet([sharedValueRef]));

      const signalId = `ts-sdk:signal:${runId}`;
      const signalPartition = `${signalId}:partition`;
      await flow.create(signalId, {
        idempotent: true,
        partitionKey: signalPartition,
        payload: { step: "created" },
        state: "created",
        type
      });
      await expect(flow.signal(signalId, {
        ifState: "created",
        partitionKey: signalPartition,
        signal: "approve",
        transitionTo: "approved"
      })).resolves.toBeDefined();
      await expect(flow.flowSignal(signalId, {
        ifState: "approved",
        partitionKey: signalPartition,
        signal: "ship",
        transitionTo: "shipped"
      })).resolves.toBeDefined();
      await expect(flow.get(signalId, { partitionKey: signalPartition })).resolves.toMatchObject({ state: "shipped" });

      const batchPartition = `ts-sdk:batch:${runId}:partition`;
      await expect(flow.createMany(batchPartition, [
        { id: `ts-sdk:batch:${runId}:a`, payload: { n: 1 } },
        { id: `ts-sdk:batch:${runId}:b`, payload: { n: 2 } }
      ], { idempotent: true, nowMs: now, runAtMs: now, state: "batch", type })).resolves.toBeDefined();
      const batchJobs = await flow.claimJobs(type, {
        limit: 2,
        nowMs: now,
        partitionKey: batchPartition,
        state: "batch",
        worker: "ts-sdk-batch-worker"
      });
      expect(batchJobs).toHaveLength(2);
      await expect(flow.completeJobs(batchJobs, { nowMs: now + 1 })).resolves.toBeDefined();
      const completedBatchRecords = await Promise.all(batchJobs.map((job) => flow.get(job.id, { partitionKey: batchPartition })));
      expect(completedBatchRecords.map((record) => record?.state).sort()).toEqual(["completed", "completed"]);

      const transitionJob = await createAndClaim(flow, type, runId, "transition");
      await expect(flow.extendLease(transitionJob.id, {
        fencingToken: transitionJob.job.fencingToken,
        leaseMs: 30_000,
        leaseToken: transitionJob.job.leaseToken,
        partitionKey: transitionJob.partitionKey
      })).resolves.toMatchObject({ id: transitionJob.id });
      await expect(flow.transition(transitionJob.id, {
        fencingToken: transitionJob.job.fencingToken,
        fromState: transitionJob.job.state,
        leaseToken: transitionJob.job.leaseToken,
        partitionKey: transitionJob.partitionKey,
        payload: { step: "ready" },
        toState: "ready"
      })).resolves.toBeDefined();
      const readyJob = await claimOne(flow, type, "ready", transitionJob.partitionKey);
      await expect(flow.complete(readyJob.id, {
        fencingToken: readyJob.fencingToken,
        leaseToken: readyJob.leaseToken,
        partitionKey: readyJob.partitionKey,
        result: { ok: true }
      })).resolves.toBeDefined();

      const retryJob = await createAndClaim(flow, type, runId, "retry", { nowMs: now });
      await expect(flow.retry(retryJob.id, {
        error: { retry: true },
        fencingToken: retryJob.job.fencingToken,
        leaseToken: retryJob.job.leaseToken,
        nowMs: now,
        partitionKey: retryJob.partitionKey,
        runAtMs: now
      })).resolves.toBeDefined();
      const retriedJob = await claimOne(flow, type, "queued", retryJob.partitionKey, { nowMs: now + 1 });
      await expect(flow.complete(retriedJob.id, {
        fencingToken: retriedJob.fencingToken,
        leaseToken: retriedJob.leaseToken,
        partitionKey: retriedJob.partitionKey
      })).resolves.toBeDefined();

      const failedJob = await createAndClaim(flow, type, runId, "fail");
      await expect(flow.fail(failedJob.id, {
        error: { failed: true },
        fencingToken: failedJob.job.fencingToken,
        leaseToken: failedJob.job.leaseToken,
        partitionKey: failedJob.partitionKey
      })).resolves.toBeDefined();
      await expect(flow.get(failedJob.id, { partitionKey: failedJob.partitionKey })).resolves.toMatchObject({ state: "failed" });
      await eventually(
        () => flow.failures(type, {
          count: 20,
          partitionKey: failedJob.partitionKey
        }),
        (records) => records.some((record) => record.id === failedJob.id),
        "FLOW.QUERY failure projection did not become ready"
      );

      const cancelJob = await createAndClaim(flow, type, runId, "cancel");
      await expect(flow.cancel(cancelJob.id, {
        fencingToken: cancelJob.job.fencingToken,
        leaseToken: cancelJob.job.leaseToken,
        partitionKey: cancelJob.partitionKey,
        reason: { cancelled: true }
      })).resolves.toBeDefined();
      await expect(flow.get(cancelJob.id, { partitionKey: cancelJob.partitionKey })).resolves.toMatchObject({ state: "cancelled" });
      await eventually(
        () => flow.terminals(type, {
          count: 50,
          partitionKey: cancelJob.partitionKey
        }),
        (records) => records.some((record) => record.id === cancelJob.id),
        "FLOW.QUERY terminal projection did not become ready"
      );

      const manyPartition = `ts-sdk:many:${runId}:partition`;
      await flow.createMany(manyPartition, [
        { id: `ts-sdk:many:${runId}:a` },
        { id: `ts-sdk:many:${runId}:b` }
      ], { nowMs: now, runAtMs: now, state: "many-transition", type });
      const manyJobs = await flow.claimJobs(type, {
        limit: 2,
        nowMs: now,
        partitionKey: manyPartition,
        state: "many-transition",
        worker: "ts-sdk-many-worker"
      });
      expect(manyJobs).toHaveLength(2);
      const firstManyJob = manyJobs[0];
      if (firstManyJob == null) {
        throw new Error("expected transition-many job");
      }
      await expect(flow.transitionMany(manyPartition, {
        fromState: firstManyJob.state,
        items: manyJobs.map(fenced),
        nowMs: now,
        toState: "many-complete"
      })).resolves.toBeDefined();
      const manyCompleteJobs = await flow.claimJobs(type, {
        limit: 2,
        nowMs: now + 1,
        partitionKey: manyPartition,
        state: "many-complete",
        worker: "ts-sdk-many-worker"
      });
      expect(manyCompleteJobs).toHaveLength(2);

      const retryManyPartition = `ts-sdk:retry-many:${runId}:partition`;
      await flow.createMany(retryManyPartition, [
        { id: `ts-sdk:retry-many:${runId}:a` },
        { id: `ts-sdk:retry-many:${runId}:b` }
      ], { nowMs: now, runAtMs: now, state: "retry-many", type });
      const retryManyJobs = await flow.claimJobs(type, {
        limit: 2,
        nowMs: now,
        partitionKey: retryManyPartition,
        state: "retry-many",
        worker: "ts-sdk-retry-many-worker"
      });
      expect(retryManyJobs).toHaveLength(2);
      await expect(flow.retryMany(retryManyPartition, retryManyJobs, {
        error: { retry: "many" },
        nowMs: now,
        runAtMs: now
      })).resolves.toBeDefined();
      const retryManyAgain = await flow.claimJobs(type, {
        limit: 2,
        nowMs: now + 1,
        partitionKey: retryManyPartition,
        state: "retry-many",
        worker: "ts-sdk-retry-many-worker"
      });
      expect(retryManyAgain).toHaveLength(2);
      await expect(flow.failMany(retryManyPartition, retryManyAgain, { error: { done: true } })).resolves.toBeDefined();

      const reclaimId = `ts-sdk:reclaim:${runId}`;
      const reclaimPartition = `${reclaimId}:partition`;
      await flow.create(reclaimId, {
        nowMs: 1_000,
        partitionKey: reclaimPartition,
        runAtMs: 1_000,
        state: "reclaim",
        type
      });
      await claimOne(flow, type, "reclaim", reclaimPartition, {
        leaseMs: 10,
        nowMs: 1_000,
        worker: "ts-sdk-reclaim-initial"
      });
      const reclaimed = await flow.reclaim(type, {
        jobOnly: true,
        leaseMs: 30_000,
        limit: 1,
        nowMs: 2_000,
        partitionKey: reclaimPartition,
        worker: "ts-sdk-reclaim-worker"
      });
      expect(reclaimed).toHaveLength(1);
      const reclaimedJob = reclaimed[0];
      if (reclaimedJob == null || !("leaseToken" in reclaimedJob)) {
        throw new Error("expected reclaimed compact job");
      }
      await expect(flow.complete(reclaimedJob.id, {
        fencingToken: reclaimedJob.fencingToken,
        leaseToken: reclaimedJob.leaseToken,
        partitionKey: reclaimedJob.partitionKey
      })).resolves.toBeDefined();

      const stuckId = `ts-sdk:stuck:${runId}`;
      const stuckPartition = `${stuckId}:partition`;
      await flow.create(stuckId, {
        nowMs: 1_000,
        partitionKey: stuckPartition,
        runAtMs: 1_000,
        state: "stuck",
        type
      });
      const stuckJob = await claimOne(flow, type, "stuck", stuckPartition, { leaseMs: 60_000, nowMs: 1_000 });
      await eventually(
        () => flow.stuck(type, {
          count: 10,
          nowMs: 120_000,
          olderThanMs: 1,
          partitionKey: stuckPartition
        }),
        (records) => records.some((record) => record.id === stuckId),
        "FLOW.QUERY stuck projection did not become ready"
      );
      await expect(flow.complete(stuckJob.id, {
        fencingToken: stuckJob.fencingToken,
        leaseToken: stuckJob.leaseToken,
        partitionKey: stuckJob.partitionKey
      })).resolves.toBeDefined();

      const parentId = `ts-sdk:parent:${runId}`;
      const parentPartition = `${parentId}:partition`;
      const rootId = `ts-sdk:root:${runId}`;
      const parentSharedValue = await flow.valuePut(
        { shared: true },
        { partitionKey: parentPartition, ttlMs: 60_000 }
      );
      const parentSharedRefValue = field(parentSharedValue, "ref");
      if (parentSharedRefValue == null) {
        throw new Error("FLOW.VALUE.PUT did not return a parent-partition ref");
      }
      const parentSharedValueRef = text(parentSharedRefValue);
      await flow.create(rootId, {
        idempotent: true,
        partitionKey: parentPartition,
        state: "root",
        type
      });
      await expect(flow.create(parentId, {
        correlationId: `corr:${runId}`,
        idempotent: true,
        parentFlowId: rootId,
        partitionKey: parentPartition,
        rootFlowId: rootId,
        state: "dispatch",
        type
      })).resolves.toBeDefined();
      const parent = await flow.get(parentId, { partitionKey: parentPartition });
      if (parent == null) {
        throw new Error("expected parent flow");
      }
      expect(parent).toMatchObject({ parentFlowId: rootId, rootFlowId: rootId });
      await expect(flow.spawnChildren(parentId, [
        {
          id: `ts-sdk:child:${runId}:a`,
          partitionKey: parentPartition,
          payload: { child: "a" },
          type,
          valueRefs: { shared: parentSharedValueRef },
          values: { childMarker: { child: "a" } }
        },
        { id: `ts-sdk:child:${runId}:b`, partitionKey: parentPartition, payload: { child: "b" }, type }
      ], {
        failure: "children_failed",
        fencingToken: parent.fencingToken,
        fromState: "dispatch",
        groupId: "fanout",
        partitionKey: parentPartition,
        success: "children_done",
        wait: "any",
        waitState: "waiting_children"
      })).resolves.toBeDefined();
      await expect(flow.get(`ts-sdk:child:${runId}:a`, {
        partitionKey: parentPartition,
        values: ["childMarker", "shared"]
      })).resolves.toMatchObject({
        values: { childMarker: { child: "a" }, shared: { shared: true } }
      });
      await eventually(
        () => flow.byParent(parentId, { partitionKey: parentPartition }),
        (records) => records.some((record) => record.id === `ts-sdk:child:${runId}:a`),
        "FLOW.QUERY parent projection did not become ready"
      );
      await eventually(
        () => flow.byRoot(rootId, { partitionKey: parentPartition }),
        (records) => records.some((record) => record.id === parentId),
        "FLOW.QUERY root projection did not become ready"
      );
      await eventually(
        () => flow.byCorrelation(`corr:${runId}`, { partitionKey: parentPartition }),
        (records) => records.some((record) => record.id === parentId),
        "FLOW.QUERY correlation projection did not become ready"
      );

      const rewindJob = await createAndClaim(flow, type, runId, "rewind");
      const historyBefore = await flow.history(rewindJob.id, { count: 10, partitionKey: rewindJob.partitionKey });
      const createdEventId = eventId(historyBefore[0]);
      await flow.complete(rewindJob.id, {
        fencingToken: rewindJob.job.fencingToken,
        leaseToken: rewindJob.job.leaseToken,
        partitionKey: rewindJob.partitionKey
      });
      await expect(flow.rewind(rewindJob.id, {
        expectState: "completed",
        partitionKey: rewindJob.partitionKey,
        returnRecord: true,
        toEvent: createdEventId
      })).resolves.toMatchObject({ state: "queued" });

      await eventually(
        () => flow.list(type, {
          count: 100,
          partitionKey: parentPartition,
          state: "waiting_children"
        }),
        (records) => records.some((record) => record.id === parentId),
        "FLOW.QUERY list projection did not become ready"
      );
      await expect(flow.info(type)).resolves.toBeTypeOf("object");
    } finally {
      await flow.close();
    }
  }, 60_000);

}

import { describe, expect, it } from "vitest";
import {
  FerricStoreClient,
  JsonCodec,
  NativeAdapter,
  RawCodec,
  StalePolicyGenerationError,
  type CommandArgument,
  type FlowRecord
} from "../../src/index.js";
import {
  binaryStateMeta,
  claimOne,
  createAndClaim,
  createManyAndClaim,
  eventually,
  expectStateMeta,
  expectSupportedOrKnownServerError,
  fenced,
  field,
  isReadonlyArray,
  httpIntegration,
  integrationClient,
  integrationExecutor,
  reconnectNativeAclSession,
  suffix,
  text,
  url,
  waitForAclProjection
} from "./live-support.js";

function opcodeValue(value: unknown): number {
  if (typeof value === "number") {
    return value;
  }
  return Number.parseInt(text(value), 0);
}

function optionsCompactResponseOpcodes(value: unknown): Record<string, number[]> | undefined {
  const capabilities = field(value, "capabilities");
  const codecs = field(capabilities, "response_codecs") ?? field(value, "response_codecs");
  const raw = field(codecs, "compact_response_opcodes");
  const entries = raw instanceof Map
    ? [...raw.entries()]
    : typeof raw === "object" && raw != null
      ? Object.entries(raw as Record<string, unknown>)
      : [];
  if (entries.length === 0) {
    return undefined;
  }

  const table: Record<string, number[]> = {};
  for (const [kind, opcodes] of entries) {
    if (!isReadonlyArray(opcodes)) {
      throw new Error(`OPTIONS compact response entry is not an opcode list: ${JSON.stringify(opcodes)}`);
    }
    table[text(kind)] = opcodes.map(opcodeValue);
  }
  return table;
}

describe("FerricStore integration", () => {
  it("rejects connection-pinned transactions before any mutation is sent", async () => {
    const flow = await integrationClient();
    const runId = suffix();
    const id = `ts-sdk:unsupported-transaction:${runId}`;

    try {
      await expect(flow.command("MULTI")).rejects.toThrow(/MULTI.*(?:pinned connection|persistent native TCP session)/i);
      await expect(flow.pipeline([
        ["MULTI"],
        ["FLOW.CREATE", id, "TYPE", `ts-sdk-tx-${runId}`, "STATE", "queued"],
        ["EXEC"]
      ])).rejects.toThrow(/MULTI.*(?:pinned connection|persistent native TCP session)/i);
      await expect(flow.get(id)).resolves.toBeUndefined();
    } finally {
      await flow.close();
    }
  });

  it("keeps native control commands out of explicit and automatic pipelines", async () => {
    const flow = await integrationClient({
      autoBatch: { enabled: true, mode: "all" }
    });

    try {
      await expect(Promise.all([flow.ping("one"), flow.ping("two")])).resolves.toEqual([
        Buffer.from("one"),
        Buffer.from("two")
      ]);
      await expect(flow.pipeline([
        ["PING", "three"],
        ["PING", "four"]
      ])).resolves.toEqual([Buffer.from("three"), Buffer.from("four")]);
    } finally {
      await flow.close();
    }
  });

  it("completes acknowledged jobs and claims replacements in one native pipeline", async () => {
    const flow = await integrationClient({ codec: new RawCodec() });
    const runId = suffix();
    const now = Date.now();
    const type = `ts-sdk:fused-refill:${runId}`;
    const partitionKey = `${type}:partition`;
    const ids = Array.from({ length: 3 }, (_, index) => `${type}:${index}`);

    try {
      await flow.createMany(partitionKey, ids.map((id) => ({ id })), {
        nowMs: now,
        runAtMs: now,
        state: "queued",
        type
      });
      const initial = await flow.claimJobs(type, {
        limit: 2,
        nowMs: now,
        partitionKey,
        state: "queued",
        worker: "ts-sdk-fused-worker"
      });
      expect(initial).toHaveLength(2);

      const result = await flow.completeJobsAndClaimJobs(initial, type, {
        jobOnly: true,
        limit: 1,
        nowMs: now + 1,
        partitionKey,
        state: "queued",
        worker: "ts-sdk-fused-worker"
      }, { nowMs: now + 1 });

      expect(result).toMatchObject({ fused: true });
      expect(result.completionError).toBeUndefined();
      expect(result.claimError).toBeUndefined();
      expect(result.claimed).toHaveLength(1);
      await expect(flow.completeJobs(result.claimed, { nowMs: now + 2 })).resolves.toBeDefined();

      const records = await Promise.all(ids.map(async (id) => await flow.get(id, { partitionKey })));
      expect(records.map((record) => record?.state)).toEqual(["completed", "completed", "completed"]);
    } finally {
      await flow.close();
    }
  });

  it.skipIf(httpIntegration())("advertises native protocol v1 capabilities and shard routing from OPTIONS", async () => {
    const flow = await integrationClient({ codec: new RawCodec() });

    try {
      const options = await flow.command("OPTIONS");
      expect(field(options, "version")).toBe(1);
      const capabilities = field(options, "capabilities");
      expect(field(capabilities, "claim_preference")).toBe(true);
      const flowQuery = field(capabilities, "flow_query");
      expect(text(field(flowQuery, "request_contract"))).toBe("ferric.flow.query.request/v1");
      expect(text(field(flowQuery, "result_contract"))).toBe("ferric.flow.query.result/v1");
      expect(Number(field(field(options, "route"), "shard_count"))).toBeGreaterThanOrEqual(1);
    } finally {
      await flow.close();
    }
  });

  it.skipIf(httpIntegration())("receives a well-formed compact response compatibility matrix from OPTIONS", async () => {
    const flow = await integrationClient({ codec: new RawCodec() });

    try {
      const advertised = optionsCompactResponseOpcodes(await flow.command("OPTIONS"));
      expect(advertised).toBeDefined();
      if (advertised != null) {
        expect(Object.keys(advertised)).not.toHaveLength(0);
        for (const opcodes of Object.values(advertised)) {
          expect(opcodes.every((opcode) => Number.isInteger(opcode) && opcode >= 0 && opcode <= 0xffff)).toBe(true);
        }
      }
    } finally {
      await flow.close();
    }
  });

  it.skipIf(httpIntegration())("receives policy replacement and generation fields in HELLO capabilities", async () => {
    const adapter = await NativeAdapter.fromUrl(url());

    try {
      const hello = await adapter.executeCommand("HELLO", "client_name", "typescript-contract-test");
      const capabilities = field(hello, "capabilities");
      const schemas = field(capabilities, "schemas");
      const policySchema = field(schemas, "FLOW.POLICY.SET");
      const fields = field(policySchema, "fields");
      expect(isReadonlyArray(fields)).toBe(true);
      expect((fields as readonly unknown[]).map(text)).toEqual(expect.arrayContaining([
        "expected_generation",
        "replace"
      ]));
    } finally {
      await adapter.close();
    }
  });

  it("runs a full Flow claim/complete cycle", async () => {
    const flow = await integrationClient({
      codec: new JsonCodec()
    });

    const runId = suffix();
    const id = `ts-sdk:flow:${runId}`;
    const type = "ts-sdk-integration";
    const now = Date.now();

    try {
      await flow.create(id, {
        idempotent: true,
        nowMs: now,
        partitionKey: id,
        payload: { hello: "world" },
        runAtMs: now,
        state: "queued",
        type
      });

      const jobs = await flow.claimDue(type, {
        leaseMs: 30_000,
        limit: 1,
        nowMs: now + 1,
        partitionKey: id,
        payload: true,
        state: "queued",
        worker: "ts-sdk-integration-worker"
      });

      expect(jobs).toHaveLength(1);
      const job = jobs[0];
      if (job == null || !("leaseToken" in job)) {
        throw new Error("expected an integration job");
      }
      expect(job).toMatchObject({
        id,
        partitionKey: id,
        payload: { hello: "world" },
        state: "running",
        type
      });

      await flow.complete(job.id, {
        fencingToken: job.fencingToken,
        leaseToken: job.leaseToken,
        partitionKey: job.partitionKey,
        result: { ok: true }
      });

      const record = await flow.get(id, { partitionKey: id });
      expect(record?.state).toBe("completed");
    } finally {
      await flow.close();
    }
  });

  it("claims full records across multiple states in one command response", async () => {
    const adapter = await integrationExecutor();
    const calls: CommandArgument[][] = [];
    const flow = new FerricStoreClient({
      async close(): Promise<void> {
        await adapter.close();
      },
      async executeCommand(...args: CommandArgument[]): Promise<unknown> {
        calls.push(args);
        return await adapter.executeCommand(...args);
      }
    }, { codec: new RawCodec() });
    const runId = suffix();
    const type = `ts-sdk-multi-state-${runId}`;
    const partitionKey = `ts-sdk:multi-state:${runId}`;
    const createdId = `${partitionKey}:created`;
    const chargedId = `${partitionKey}:charged`;
    const ids = [createdId, chargedId];
    const now = Date.now();

    try {
      await flow.create(createdId, {
        attributes: { tenant: "acme" },
        nowMs: now,
        partitionKey,
        payload: Buffer.from("created-payload"),
        runAtMs: now,
        stateMeta: { phase: "created" },
        state: "created",
        type,
        values: { attempt: "created" }
      });
      await flow.create(chargedId, {
        attributes: { tenant: "acme" },
        nowMs: now,
        partitionKey,
        payload: Buffer.from("charged-payload"),
        runAtMs: now,
        stateMeta: { phase: "charged" },
        state: "charged",
        type,
        values: { attempt: "charged" }
      });

      const jobs = await flow.claimDue(type, {
        leaseMs: 30_000,
        limit: 2,
        nowMs: now + 1,
        partitionKey,
        values: ["attempt"],
        states: ["created", "charged"],
        worker: "ts-sdk-multi-state-worker"
      });

      expect(jobs.map((job) => job.id).sort()).toEqual([...ids].sort());
      expect(
        jobs.map((job) => (job.payload as Buffer).toString("utf8")).sort()
      ).toEqual(["charged-payload", "created-payload"]);
      for (const job of jobs) {
        const record = job as FlowRecord;
        expect(record.attributes?.tenant).toEqual(Buffer.from("acme"));
        const currentStateMeta = record.stateMeta?.[record.runState ?? "unknown"];
        const phase = currentStateMeta != null && typeof currentStateMeta === "object"
          ? (currentStateMeta as Record<string, unknown>).phase
          : undefined;
        expect(Buffer.isBuffer(phase)).toBe(true);
        expect(Buffer.isBuffer(record.values?.attempt)).toBe(true);
      }
      expect(calls.filter((call) => call[0] === "FLOW.CLAIM_DUE")).toHaveLength(1);
      expect(calls.find((call) => call[0] === "FLOW.CLAIM_DUE")).toEqual(expect.arrayContaining([
        "RETURN", "RECORDS"
      ]));
      expect(calls.some((call) => call[0] === "FLOW.GET")).toBe(false);
      for (const job of jobs) {
        await flow.complete(job.id, {
          fencingToken: job.fencingToken,
          leaseToken: job.leaseToken,
          nowMs: now + 2,
          partitionKey
        });
      }

      const reclaimId = `${partitionKey}:reclaim`;
      await flow.create(reclaimId, {
        attributes: { tenant: "acme" },
        nowMs: now + 10,
        partitionKey,
        payload: Buffer.from("reclaim-payload"),
        runAtMs: now + 10,
        state: "created",
        stateMeta: { phase: "reclaim" },
        type,
        values: { attempt: "reclaim" }
      });
      await expect(flow.claimDue(type, {
        jobOnly: true,
        leaseMs: 1,
        limit: 1,
        nowMs: now + 11,
        partitionKey,
        payload: true,
        state: "created",
        values: ["attempt"],
        worker: "ts-sdk-reclaim-worker"
      })).resolves.toEqual([expect.objectContaining({
        id: reclaimId,
        values: { attempt: Buffer.from("reclaim") }
      })]);
      const reclaimed = await flow.reclaim(type, {
        jobOnly: true,
        leaseMs: 30_000,
        limit: 1,
        nowMs: now + 13,
        partitionKey,
        payload: true,
        values: ["attempt"],
        worker: "ts-sdk-reclaim-worker-2"
      });
      const reclaimedRecord = reclaimed[0] as FlowRecord | undefined;
      expect(reclaimedRecord?.attributes?.tenant).toEqual(Buffer.from("acme"));
      expect(reclaimedRecord?.id).toBe(reclaimId);
      const reclaimedStateMeta = reclaimedRecord?.stateMeta?.created;
      const reclaimedPhase = reclaimedStateMeta != null && typeof reclaimedStateMeta === "object"
        ? (reclaimedStateMeta as Record<string, unknown>).phase
        : undefined;
      expect(Buffer.isBuffer(reclaimedPhase)).toBe(true);
      expect(reclaimedRecord?.values?.attempt).toEqual(Buffer.from("reclaim"));
      expect(calls.filter((call) => call[0] === "FLOW.GET")).toHaveLength(0);
      expect(calls.filter((call) => call[0] === "FLOW.RECLAIM").at(-1)).toEqual(expect.arrayContaining([
        "RETURN", "RECORDS"
      ]));
      const reclaimedJob = reclaimed[0];
      if (reclaimedJob == null || !("leaseToken" in reclaimedJob)) throw new Error("expected reclaimed record");
      await flow.complete(reclaimId, {
        fencingToken: reclaimedJob.fencingToken,
        leaseToken: reclaimedJob.leaseToken,
        nowMs: now + 14,
        partitionKey
      });
    } finally {
      await flow.close();
    }
  });

  it("stores state metadata and policy indexed state metadata", async () => {
    const flow = await integrationClient({ codec: new JsonCodec() });
    const runId = suffix();
    const type = `ts-sdk-state-meta-${runId}`;
    const id = `ts-sdk:state-meta:${runId}`;
    const partitionKey = `${id}:partition`;
    const now = Date.now();

    try {
      await expect(flow.installPolicy(type, { indexedStateMeta: "version" })).resolves.toBeDefined();
      const policy = await flow.policyGet(type);
      expect(policy.indexedStateMeta).toBe("version");

      await expect(flow.create(id, {
        idempotent: true,
        nowMs: now,
        partitionKey,
        runAtMs: now,
        state: "accept",
        stateMeta: { owner: "risk", version: "1" },
        type
      })).resolves.toBeDefined();

      await expect(flow.get(id, { partitionKey })).resolves.toMatchObject({
        indexedStateMeta: "version",
        stateMeta: {
          accept: binaryStateMeta({ owner: "risk", version: "1" })
        }
      });

      await eventually(
        () => flow.search(type, {
          partitionKey,
          state: "accept",
          stateMeta: { version: "1" }
        }),
        (records) => records.some((record) => record.id === id),
        "FLOW.QUERY state metadata projection did not become ready"
      );

      const job = await claimOne(flow, type, "accept", partitionKey, { nowMs: now + 1 });
      await expect(flow.complete(id, {
        fencingToken: job.fencingToken,
        leaseToken: job.leaseToken,
        nowMs: now + 2,
        partitionKey,
        stateMeta: { version: "3" }
      })).resolves.toBeDefined();

      await expect(flow.get(id, { partitionKey })).resolves.toMatchObject({
        stateMeta: {
          accept: binaryStateMeta({ owner: "risk", version: "1" }),
          completed: binaryStateMeta({ version: "3" })
        }
      });
    } finally {
      await flow.close();
    }
  });

  it("patches, replaces, and generation-fences policies atomically", async () => {
    const flow = await integrationClient();
    const type = `ts-sdk-policy-cas-${suffix()}`;

    try {
      const initial = await flow.installPolicy(type, {
        maxActiveMs: 1_000,
        retentionTtlMs: 86_400_123,
        retry: {
          maxRetries: 1,
          backoff: "fixed",
          baseMs: 1,
          maxMs: 2,
          jitterPct: 0,
          exhaustedTo: "failed"
        },
        states: {
          queued: {
            mode: "fifo",
            retry: {
              maxRetries: 1,
              backoff: "fixed",
              baseMs: 1,
              maxMs: 2,
              jitterPct: 0,
              exhaustedTo: "failed"
            }
          }
        }
      });
      expect(initial.retention.ttlMs).toBe(86_400_123);
      expect(initial.retry).toMatchObject({
        backoff: { baseMs: 1, jitterPct: 0, kind: "fixed", maxMs: 2 },
        exhaustedTo: "failed",
        maxRetries: 1
      });
      expect(initial.states?.queued).toMatchObject({
        mode: "fifo",
        retry: {
          backoff: { baseMs: 1, jitterPct: 0, kind: "fixed", maxMs: 2 },
          exhaustedTo: "failed",
          maxRetries: 1
        }
      });
      const patched = await flow.installPolicy(type, {
        expectedGeneration: initial.generation,
        maxActiveMs: 2_000
      });
      expect(patched).toMatchObject({
        generation: initial.generation + 1,
        maxActiveMs: 2_000,
        states: { queued: { mode: "fifo" } }
      });

      await expect(flow.installPolicy(type, {
        expectedGeneration: initial.generation,
        maxActiveMs: 3_000
      })).rejects.toBeInstanceOf(StalePolicyGenerationError);
      await expect(flow.policyGet(type)).resolves.toMatchObject({
        generation: patched.generation,
        maxActiveMs: 2_000,
        states: { queued: { mode: "fifo" } }
      });

      const replaced = await flow.installPolicy(type, {
        expectedGeneration: patched.generation,
        replace: true
      });
      expect(replaced.generation).toBe(patched.generation + 1);
      expect(replaced.maxActiveMs).toBeUndefined();
      expect(replaced.states).toEqual({});
    } finally {
      await flow.close();
    }
  });

  it("enforces FIFO state policy edges on the real server", async () => {
    const flow = await integrationClient({ codec: new JsonCodec() });
    const runId = suffix();
    const parallelType = `ts-sdk-fifo-default-${runId}`;
    const fifoType = `ts-sdk-fifo-policy-${runId}`;
    const partition = `ts-sdk:fifo:${runId}:partition`;
    const now = Date.now();

    try {
      for (const name of ["first", "second"]) {
        await expect(flow.create(`ts-sdk:fifo-default:${runId}:${name}`, {
          nowMs: now,
          partitionKey: partition,
          payload: { name },
          priority: 1,
          runAtMs: now,
          state: "queued",
          type: parallelType
        })).resolves.toBeDefined();
      }

      await expect(flow.claimJobs(parallelType, {
        limit: 2,
        nowMs: now + 1,
        partitionKey: partition,
        priority: 1,
        state: "queued",
        worker: "ts-sdk-default-parallel-worker"
      })).resolves.toHaveLength(2);

      await expect(flow.installPolicy(fifoType, {
        states: {
          queued: { mode: "fifo" },
          start: { mode: "parallel" }
        }
      })).resolves.toBeDefined();
      expect((await flow.policyGet(fifoType, { state: "queued" })).mode).toBe("fifo");
      expect((await flow.policyGet(fifoType, { state: "start" })).mode).toBe("parallel");

      const fifoPartitions = [`${partition}:a`, `${partition}:b`];
      const firstIds = fifoPartitions.map((_key, index) => `ts-sdk:fifo:${runId}:${index}:first`);
      const secondIds = fifoPartitions.map((_key, index) => `ts-sdk:fifo:${runId}:${index}:second`);
      for (let index = 0; index < fifoPartitions.length; index += 1) {
        const partitionKey = fifoPartitions[index];
        const firstId = firstIds[index];
        const secondId = secondIds[index];
        if (partitionKey == null || firstId == null || secondId == null) throw new Error("missing FIFO fixture");
        await flow.create(firstId, {
          nowMs: now + 2,
          partitionKey,
          runAtMs: now + 2,
          state: "queued",
          type: fifoType
        });
        await flow.create(secondId, {
          nowMs: now + 3,
          partitionKey,
          runAtMs: now + 3,
          state: "queued",
          type: fifoType
        });
      }
      const firstWave = await flow.claimJobs(fifoType, {
        limit: 4,
        nowMs: now + 4,
        partitionKeys: fifoPartitions,
        state: "queued",
        worker: "ts-sdk-fifo-wave-one"
      });
      expect(firstWave.map((job) => job.id).sort()).toEqual([...firstIds].sort());
      for (const job of firstWave) {
        await flow.complete(job.id, {
          fencingToken: job.fencingToken,
          leaseToken: job.leaseToken,
          nowMs: now + 5,
          partitionKey: job.partitionKey
        });
      }
      const secondWave = await flow.claimJobs(fifoType, {
        limit: 4,
        nowMs: now + 6,
        partitionKeys: fifoPartitions,
        state: "queued",
        worker: "ts-sdk-fifo-wave-two"
      });
      expect(secondWave.map((job) => job.id).sort()).toEqual([...secondIds].sort());

      await expect(flow.create(`ts-sdk:fifo-no-partition:${runId}`, {
        nowMs: now + 10,
        payload: { bad: "missing-partition" },
        runAtMs: now + 10,
        state: "queued",
        type: fifoType
      })).rejects.toThrow(/partition_key is required for fifo state/i);

      await expect(flow.create(`ts-sdk:fifo-priority:${runId}`, {
        nowMs: now + 11,
        partitionKey: partition,
        payload: { bad: "priority" },
        priority: 1,
        runAtMs: now + 11,
        state: "queued",
        type: fifoType
      })).rejects.toThrow(/priority is not supported for fifo state/i);

      const transitionId = `ts-sdk:fifo-transition:${runId}`;
      await flow.create(transitionId, {
        nowMs: now + 20,
        payload: { step: "start" },
        runAtMs: now + 20,
        state: "start",
        type: fifoType
      });
      const startJobs = await flow.claimJobs(fifoType, {
        limit: 1,
        nowMs: now + 21,
        state: "start",
        worker: "ts-sdk-fifo-transition-worker"
      });
      expect(startJobs).toHaveLength(1);
      const startJob = startJobs[0];
      if (startJob == null) {
        throw new Error("expected start job");
      }
      expect(startJob.partitionKey).toBeDefined();

      await expect(flow.transition(transitionId, {
        fencingToken: startJob.fencingToken,
        fromState: startJob.state,
        leaseToken: startJob.leaseToken,
        nowMs: now + 22,
        runAtMs: now + 22,
        toState: "queued"
      })).rejects.toThrow(/partition_key is required for fifo state/i);

      await expect(flow.transition(transitionId, {
        fencingToken: startJob.fencingToken,
        fromState: startJob.state,
        leaseToken: startJob.leaseToken,
        nowMs: now + 23,
        partitionKey: startJob.partitionKey,
        runAtMs: now + 23,
        toState: "queued"
      })).resolves.toBeDefined();

      const queued = await flow.claimJobs(fifoType, {
        limit: 1,
        nowMs: now + 24,
        partitionKey: startJob.partitionKey,
        state: "queued",
        worker: "ts-sdk-fifo-queued-worker"
      });
      expect(queued.map((job) => job.id)).toEqual([transitionId]);
    } finally {
      await flow.close();
    }
  });

  it("stores state metadata for every flow mutation command", async () => {
    const flow = await integrationClient({ codec: new JsonCodec() });
    const runId = suffix();
    const type = `ts-sdk-state-meta-all-${runId}`;
    const now = Date.now();

    try {
      await flow.installPolicy(type, { indexedStateMeta: "version" });

      const createId = `ts-sdk:state-meta-create:${runId}`;
      const createPartition = `${createId}:partition`;
      await flow.create(createId, {
        nowMs: now,
        partitionKey: createPartition,
        runAtMs: now,
        state: "created",
        stateMeta: { version: "1" },
        type
      });
      expectStateMeta(await flow.get(createId, { partitionKey: createPartition }), "created", { version: "1" });

      const transitionJob = await createAndClaim(flow, type, runId, "state-meta-transition", { nowMs: now, state: "transition-start" });
      await flow.transition(transitionJob.id, {
        fencingToken: transitionJob.job.fencingToken,
        fromState: transitionJob.job.state,
        leaseToken: transitionJob.job.leaseToken,
        nowMs: now + 1,
        partitionKey: transitionJob.partitionKey,
        stateMeta: { version: "2" },
        toState: "transition-next"
      });
      expectStateMeta(await flow.get(transitionJob.id, { partitionKey: transitionJob.partitionKey }), "transition-next", { version: "2" });

      const completeJob = await createAndClaim(flow, type, runId, "state-meta-complete", { nowMs: now, state: "complete-start" });
      await flow.complete(completeJob.id, {
        fencingToken: completeJob.job.fencingToken,
        leaseToken: completeJob.job.leaseToken,
        nowMs: now + 2,
        partitionKey: completeJob.partitionKey,
        stateMeta: { version: "3" }
      });
      expectStateMeta(await flow.get(completeJob.id, { partitionKey: completeJob.partitionKey }), "completed", { version: "3" });

      const retryJob = await createAndClaim(flow, type, runId, "state-meta-retry", { nowMs: now, state: "retry-start" });
      await flow.retry(retryJob.id, {
        fencingToken: retryJob.job.fencingToken,
        leaseToken: retryJob.job.leaseToken,
        nowMs: now + 3,
        partitionKey: retryJob.partitionKey,
        runAtMs: now + 3,
        stateMeta: { version: "4" }
      });
      expectStateMeta(await flow.get(retryJob.id, { partitionKey: retryJob.partitionKey }), "retry-start", { version: "4" });

      const failJob = await createAndClaim(flow, type, runId, "state-meta-fail", { nowMs: now, state: "fail-start" });
      await flow.fail(failJob.id, {
        fencingToken: failJob.job.fencingToken,
        leaseToken: failJob.job.leaseToken,
        nowMs: now + 4,
        partitionKey: failJob.partitionKey,
        stateMeta: { version: "5" }
      });
      expectStateMeta(await flow.get(failJob.id, { partitionKey: failJob.partitionKey }), "failed", { version: "5" });

      const cancelJob = await createAndClaim(flow, type, runId, "state-meta-cancel", { nowMs: now, state: "cancel-start" });
      await flow.cancel(cancelJob.id, {
        fencingToken: cancelJob.job.fencingToken,
        leaseToken: cancelJob.job.leaseToken,
        nowMs: now + 5,
        partitionKey: cancelJob.partitionKey,
        stateMeta: { version: "6" }
      });
      expectStateMeta(await flow.get(cancelJob.id, { partitionKey: cancelJob.partitionKey }), "cancelled", { version: "6" });

      const createManyIds = [`ts-sdk:state-meta-create-many:${runId}:a`, `ts-sdk:state-meta-create-many:${runId}:b`];
      const createManyPartition = `ts-sdk:state-meta-create-many:${runId}:partition`;
      await flow.createMany(createManyPartition, createManyIds.map((id) => ({ id })), {
        nowMs: now,
        runAtMs: now,
        state: "create-many",
        stateMeta: { version: "7" },
        type
      });
      for (const id of createManyIds) {
        expectStateMeta(await flow.get(id, { partitionKey: createManyPartition }), "create-many", { version: "7" });
      }

      const transitionMany = await createManyAndClaim(flow, type, runId, "state-meta-transition-many", "transition-many-start", now);
      const transitionManyState = transitionMany.jobs[0]?.state;
      if (transitionManyState == null) {
        throw new Error("expected transitionMany state");
      }
      await flow.transitionMany(transitionMany.partitionKey, {
        fromState: transitionManyState,
        items: transitionMany.jobs.map(fenced),
        nowMs: now + 6,
        stateMeta: { version: "8" },
        toState: "transition-many-next"
      });
      for (const id of transitionMany.ids) {
        expectStateMeta(await flow.get(id, { partitionKey: transitionMany.partitionKey }), "transition-many-next", { version: "8" });
      }

      const completeMany = await createManyAndClaim(flow, type, runId, "state-meta-complete-many", "complete-many-start", now);
      await flow.completeMany(completeMany.partitionKey, completeMany.jobs, {
        nowMs: now + 7,
        stateMeta: { version: "9" }
      });
      for (const id of completeMany.ids) {
        expectStateMeta(await flow.get(id, { partitionKey: completeMany.partitionKey }), "completed", { version: "9" });
      }

      const retryMany = await createManyAndClaim(flow, type, runId, "state-meta-retry-many", "retry-many-start", now);
      await flow.retryMany(retryMany.partitionKey, retryMany.jobs, {
        nowMs: now + 8,
        runAtMs: now + 8,
        stateMeta: { version: "10" }
      });
      for (const id of retryMany.ids) {
        expectStateMeta(await flow.get(id, { partitionKey: retryMany.partitionKey }), "retry-many-start", { version: "10" });
      }

      const failMany = await createManyAndClaim(flow, type, runId, "state-meta-fail-many", "fail-many-start", now);
      await flow.failMany(failMany.partitionKey, failMany.jobs, {
        nowMs: now + 9,
        stateMeta: { version: "11" }
      });
      for (const id of failMany.ids) {
        expectStateMeta(await flow.get(id, { partitionKey: failMany.partitionKey }), "failed", { version: "11" });
      }

      const cancelManyIds = [`ts-sdk:state-meta-cancel-many:${runId}:a`, `ts-sdk:state-meta-cancel-many:${runId}:b`];
      const cancelManyPartition = `ts-sdk:state-meta-cancel-many:${runId}:partition`;
      await flow.createMany(cancelManyPartition, cancelManyIds.map((id) => ({ id })), {
        nowMs: now,
        runAtMs: now,
        state: "cancel-many-start",
        type
      });
      await flow.cancelMany(cancelManyPartition, cancelManyIds.map((id) => ({ fencingToken: 0, id, partitionKey: cancelManyPartition })), {
        nowMs: now + 10,
        stateMeta: { version: "12" }
      });
      for (const id of cancelManyIds) {
        expectStateMeta(await flow.get(id, { partitionKey: cancelManyPartition }), "cancelled", { version: "12" });
      }
    } finally {
      await flow.close();
    }
  }, 20_000);

  it("covers server control, ACL, capabilities, and topology diagnostics", async () => {
    let flow = await integrationClient({ codec: new JsonCodec() });
    const runId = suffix();
    const type = `ts-sdk-diagnostics-${runId}`;
    const id = `ts-sdk:diagnostics:${runId}`;
    const partitionKey = `${id}:partition`;

    try {
      expect(await flow.ping()).toSatisfy((value: unknown) => value === true || text(value) === "PONG");
      expect(text(await flow.ping("hello"))).toBe("hello");

      const pipeline = await flow.pipeline([
        ["FLOW.CREATE", id, "TYPE", type, "STATE", "queued", "PARTITION", partitionKey],
        ["FLOW.GET", id, "PARTITION", partitionKey]
      ]);
      expect(field(pipeline[1], "id")).toBeDefined();
      expect(text(field(pipeline[1], "state"))).toBe("queued");

      const capabilities = await flow.capabilities();
      expect(field(capabilities, "acl_management")).toBe(true);
      expect(field(capabilities, "flow_observability")).toBe(true);
      expect(field(capabilities, "sdk")).toBe(true);

      expect(text(await flow.clusterRole())).not.toBe("");
      if (!httpIntegration()) {
        const topologyClient = await FerricStoreClient.fromUrls([url()], {
          codec: new JsonCodec(),
          reconnect: false
        });
        try {
          const topology = await topologyClient.refreshTopology();
          expect(topology.endpoints.size).toBeGreaterThanOrEqual(1);
          expect((await topologyClient.route(partitionKey)).endpoint.host).not.toBe("");
        } finally {
          await topologyClient.close();
        }
      }

      await expect(flow.aclSetUser(`ts-sdk-${runId}`, ["off"])).resolves.toBe(true);
      await expect(flow.aclGetUser("default")).resolves.toBeDefined();
      await expect(flow.aclList()).resolves.not.toHaveLength(0);
      if (!httpIntegration()) {
        const aclWhoami = await expectSupportedOrKnownServerError(
          flow.aclWhoami(),
          /unsupported|unknown|not supported|not enabled|invalid/i
        );
        if (aclWhoami != null) expect(aclWhoami).toBe("default");
      }
      await expect(flow.aclSave()).resolves.toBe(true);
      if (!httpIntegration()) {
        let aclLoadConnectionClosed = false;
        const aclLoad = await expectSupportedOrKnownServerError(
          flow.aclLoad().catch((error: unknown) => {
            aclLoadConnectionClosed = error instanceof Error && /connection closed/i.test(error.message);
            throw error;
          }),
          /unsupported|unknown|not supported|not enabled|invalid|no config file|connection closed/i
        );
        if (aclLoad != null || aclLoadConnectionClosed) {
          flow = await reconnectNativeAclSession(flow);
        } else {
          await flow.close();
          flow = await integrationClient({ codec: new JsonCodec() });
        }
      }
      await expect(
        waitForAclProjection(async () => await flow.aclDelUser(`ts-sdk-${runId}`))
      ).resolves.toBeGreaterThanOrEqual(1);

      if (!httpIntegration()) {
        await expect(flow.auth("bad-password")).rejects.toThrow(/stable single connection/i);
        const stableClient = await FerricStoreClient.fromUrl(url(), {
          codec: new JsonCodec(),
          reconnect: false
        });
        try {
          await expectSupportedOrKnownServerError(stableClient.auth("bad-password"));
        } finally {
          await stableClient.close();
        }
      }
    } finally {
      await flow.close();
    }
  });
});

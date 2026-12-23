import { afterEach, describe, expect, it, vi } from "vitest";
import { FerricStoreClient, QueueClient, WorkflowClient } from "../src/index.js";
import type { CommandExecutor } from "../src/adapters.js";
import type { Command, CommandArgument } from "../src/internal.js";
import { WorkerDrain } from "../src/worker-drain.js";

/** Claims each batch once, and remembers what became of every Flow. */
class Server implements CommandExecutor {
  readonly completed: string[] = [];
  readonly released: string[] = [];
  readonly reasons = new Set<unknown>();
  readonly retried: string[] = [];
  claims = 0;
  completeError?: Error;
  /** The server's error for a Flow it does not release. */
  releaseError?: (id: string) => string | undefined;
  onClaim?: () => Promise<void>;

  constructor(private readonly batches: string[][]) {}

  async executeCommand(...args: CommandArgument[]): Promise<unknown> {
    const [name] = args;
    if (name === "FLOW.CLAIM_DUE") {
      this.claims += 1;
      await this.onClaim?.();
      return (this.batches.shift() ?? []).map((id) => [id, "tenant", Buffer.from(`lease-${id}`), 1, "queued"]);
    }
    if (name === "FLOW.COMPLETE_MANY") return this.record(this.completed, items(args), this.completeError);
    if (name === "FLOW.COMPLETE") return this.record(this.completed, [text(args[1])], this.completeError);
    if (name === "FLOW.RETRY") return this.record(this.retried, [text(args[1])]);
    if (name === "FLOW.RELEASE_MANY") {
      this.reasons.add(args[args.indexOf("REASON") + 1]);
      return items(args).map((id) => {
        const error = this.releaseError?.(id);
        if (error != null) return [Buffer.from("error"), Buffer.from(error)];
        this.released.push(id);
        return Buffer.from("OK");
      });
    }
    return Buffer.from("OK");
  }

  private record(into: string[], ids: string[], error?: Error): unknown {
    if (error != null) throw error;
    into.push(...ids);
    return Buffer.from("OK");
  }
}

function items(args: readonly CommandArgument[]): string[] {
  const width = args[1] === "MIXED" ? 4 : 3;
  return args.slice(args.indexOf("ITEMS") + 1).filter((_, index) => index % width === 0).map(String);
}

function text(value: CommandArgument | undefined): string {
  if (typeof value === "string") return value;
  if (Buffer.isBuffer(value)) return value.toString("utf8");
  if (value instanceof Uint8Array) return Buffer.from(value).toString("utf8");
  return typeof value === "number" || typeof value === "bigint" || typeof value === "boolean"
    ? String(value)
    : "";
}

function gate(): { open: () => void; opened: Promise<void> } {
  let open: () => void = () => undefined;
  const opened = new Promise<void>((resolve) => {
    open = resolve;
  });
  return { open, opened };
}

const base = { batchSize: 10, claimPayload: false, idleSleepMs: 1, leaseRenewal: false } as const;

function queueWorker(server: Server, options: Record<string, unknown> = {}) {
  return new QueueClient(new FerricStoreClient(server)).queue("email").worker({ ...base, ...options });
}

function sorted(ids: readonly string[]): string[] {
  return [...ids].sort();
}

afterEach(() => vi.restoreAllMocks());

describe.each(["wave", "continuous"] as const)("queue worker drain with %s refill", (refillStrategy) => {
  it("finishes what runs and hands back what did not start, at once", async () => {
    const server = new Server([["a", "b", "c", "d"]]);
    // The server over-returns, so two Flows wait behind the two that run.
    const worker = queueWorker(server, { batchSize: 2, concurrency: 2, refillStrategy });
    const started: string[] = [];
    const handlers = gate();
    const both = gate();
    const running = worker.run(async (job) => {
      started.push(job.id);
      if (started.length === 2) both.open();
      await handlers.opened;
    });
    await both.opened;
    const draining = worker.drain({ reason: "deploy" });
    await vi.waitFor(() => expect(sorted(server.released)).toEqual(["c", "d"]));
    expect(server.completed).toEqual([]);
    handlers.open();
    expect(await draining).toEqual({ released: 2, timedOut: false });
    await running;
    expect(sorted(server.completed)).toEqual(["a", "b"]);
    expect(server.reasons).toEqual(new Set(["deploy"]));
    const claims = server.claims;
    await new Promise((resolve) => setTimeout(resolve, 10));
    expect(server.claims).toBe(claims);
  });

  it("out of time, completes what finished and hands back the rest", async () => {
    const server = new Server([["a", "b", "c"]]);
    const worker = queueWorker(server, { concurrency: 3, refillStrategy });
    const handlers = gate();
    const all = gate();
    let started = 0;
    const running = worker.run(async (job) => {
      started += 1;
      if (started === 3) all.open();
      if (job.id === "b") await handlers.opened;
      if (job.id === "c") {
        await handlers.opened;
        throw new Error("late");
      }
    });
    await all.opened;
    expect(await worker.drain({ timeoutMs: 20 })).toEqual({ released: 2, timedOut: true });
    expect(server.completed).toEqual(["a"]);
    expect(sorted(server.released)).toEqual(["b", "c"]);
    handlers.open();
    await running;
    expect(server.completed).toEqual(["a"]);
    expect(server.retried).toEqual([]);
  });

  it("hands back a claim that was answered after the drain began", async () => {
    const server = new Server([["a", "b"]]);
    const claim = gate();
    const claiming = gate();
    server.onClaim = async () => {
      claiming.open();
      await claim.opened;
    };
    const worker = queueWorker(server, { concurrency: 2, refillStrategy });
    const handled = vi.fn();
    const running = worker.run(handled);
    await claiming.opened;
    const draining = worker.drain();
    claim.open();
    expect(await draining).toEqual({ released: 2, timedOut: false });
    await running;
    expect(handled).not.toHaveBeenCalled();
    expect(sorted(server.released)).toEqual(["a", "b"]);
  });

  it("can run again afterwards", async () => {
    const batches: string[][] = [];
    const server = new Server(batches);
    const worker = queueWorker(server, { refillStrategy });
    const first = worker.run(() => undefined);
    await worker.drain();
    await first;
    batches.push(["a"]);
    const second = worker.run(() => undefined);
    await vi.waitFor(() => expect(server.completed).toEqual(["a"]));
    await worker.drain();
    await second;
    expect(server.released).toEqual([]);
  });
});

describe("queue worker drain", () => {
  it("hands back a whole batch whose handler runs out of time", async () => {
    const server = new Server([["a", "b"]]);
    const worker = queueWorker(server);
    const handler = gate();
    const started = gate();
    const running = worker.runBatchOnce(async () => {
      started.open();
      await handler.opened;
    });
    await started.opened;
    expect(await worker.drain({ timeoutMs: 5 })).toEqual({ released: 2, timedOut: true });
    await expect(worker.runOnce(() => undefined)).rejects.toThrow(/still has handlers running/);
    handler.open();
    expect((await running).completed).toBe(0);
    expect(server.completed).toEqual([]);
  });

  it("ignores a lease that is gone and reports any other failure once the rest is done", async () => {
    const lost = new Server([["a", "b"]]);
    lost.releaseError = (id) => id === "a" ? "ERR stale flow lease" : undefined;
    const first = queueWorker(lost, { concurrency: 2 });
    const never = new Promise<void>(() => undefined);
    let started = gate();
    void first.runOnce(async () => {
      started.open();
      await never;
    });
    await started.opened;
    expect(await first.drain({ timeoutMs: 5 })).toEqual({ released: 1, timedOut: true });

    const old = new Server([["a", "b"]]);
    old.releaseError = () => "ERR unknown command 'FLOW.RELEASE_MANY'";
    const second = queueWorker(old, { concurrency: 2, refillStrategy: "wave" });
    started = gate();
    void second.runOnce(async (job) => {
      if (job.id === "a") return;
      started.open();
      await never;
    });
    await started.opened;
    await expect(second.drain({ timeoutMs: 5 })).rejects.toThrow(/unknown command/);
    expect(old.completed).toEqual(["a"]);
  });

  it("hands back what still runs when completing the others fails", async () => {
    const server = new Server([["a", "b"]]);
    server.completeError = new Error("connection lost");
    const worker = queueWorker(server, { concurrency: 2, refillStrategy: "wave" });
    const started = gate();
    void worker.runOnce(async (job) => {
      if (job.id === "a") return;
      started.open();
      await new Promise<void>(() => undefined);
    });
    await started.opened;
    await expect(worker.drain({ timeoutMs: 5 })).rejects.toThrow("connection lost");
    expect(server.released).toEqual(["b"]);
  });

  it("answers an idle worker, refuses a bad option and shares one drain", async () => {
    const worker = queueWorker(new Server([]));
    await expect(worker.drain({ timeoutMs: -1 })).rejects.toThrow(/timeoutMs/);
    await expect(worker.drain({ reason: "" })).rejects.toThrow(/reason/);
    const [one, two] = await Promise.all([worker.drain(), worker.drain()]);
    expect(one).toEqual({ released: 0, timedOut: false });
    expect(two).toBe(one);
  });
});

describe.each(["wave", "continuous"] as const)("workflow worker drain with %s refill", (refillStrategy) => {
  function workflowWorker(server: Server, handler: (id: string) => Promise<unknown>, concurrency: number) {
    const workflow = new WorkflowClient(new FerricStoreClient(server)).workflow({ type: "order" });
    workflow.state("queued", async (ctx) => await handler(ctx.id), { claimPayload: false, claimRecord: false });
    return workflow.worker({ ...base, batchSize: concurrency, concurrency, refillStrategy });
  }

  it("finishes what runs and hands back what did not start", async () => {
    const server = new Server([["a", "b", "c"]]);
    const handler = gate();
    const started = gate();
    const worker = workflowWorker(server, async () => {
      started.open();
      await handler.opened;
    }, 1);
    const running = worker.run();
    await started.opened;
    const draining = worker.drain();
    await vi.waitFor(() => expect(sorted(server.released)).toEqual(["b", "c"]));
    handler.open();
    expect(await draining).toEqual({ released: 2, timedOut: false });
    await running;
    expect(server.completed).toEqual(["a"]);
  });

  it("out of time, hands back what still runs and drops its late outcome", async () => {
    const server = new Server([["a", "b", "c"]]);
    const handler = gate();
    const all = gate();
    let started = 0;
    const worker = workflowWorker(server, async (id) => {
      started += 1;
      if (started === 3) all.open();
      if (id === "a") return;
      await handler.opened;
      if (id === "c") throw new Error("late");
    }, 3);
    const running = worker.run();
    await all.opened;
    expect(await worker.drain({ timeoutMs: 20 })).toEqual({ released: 2, timedOut: true });
    expect(server.completed).toEqual(["a"]);
    handler.open();
    await running;
    expect(server.completed).toEqual(["a"]);
    expect(server.retried).toEqual([]);
  });
});

describe("blocking workers without external signal during drain", () => {
  it.each(["wave", "continuous"] as const)(
    "caps blockMs=0 and large blockMs on QueueWorker (%s) so drain finishes cleanly",
    async (refillStrategy) => {
      for (const configuredBlockMs of [0, 60_000]) {
        const observedBlocks: number[] = [];
        const blocking = gate();
        const executor: CommandExecutor = {
          async executeCommand(...args: CommandArgument[]): Promise<unknown> {
            if (args[0] === "FLOW.CLAIM_DUE") {
              const idx = args.indexOf("BLOCK");
              const blockMs = idx >= 0 ? Number(args[idx + 1]) : -1;
              observedBlocks.push(blockMs);
              blocking.open();
              if (blockMs === 0) {
                await new Promise<void>(() => undefined);
              } else {
                await new Promise((resolve) => setTimeout(resolve, blockMs));
              }
              return [];
            }
            return Buffer.from("OK");
          }
        };
        const worker = new QueueClient(new FerricStoreClient(executor)).queue("email").worker({
          abortPollMs: 20,
          batchSize: 10,
          blockMs: configuredBlockMs,
          claimPayload: false,
          idleSleepMs: 1,
          leaseRenewal: false,
          refillStrategy
        });
        const running = worker.run(() => undefined);
        await blocking.opened;
        const startedAt = Date.now();
        const result = await worker.drain({ timeoutMs: 250 });
        const elapsedMs = Date.now() - startedAt;
        await running;

        expect(result).toEqual({ released: 0, timedOut: false });
        expect(observedBlocks.length).toBeGreaterThan(0);
        expect(observedBlocks.every((ms) => ms === 20)).toBe(true);
        expect(elapsedMs).toBeLessThan(200);
      }
    }
  );

  it.each(["wave", "continuous"] as const)(
    "caps blockMs=0 and large blockMs on WorkflowWorker (%s) so drain finishes cleanly",
    async (refillStrategy) => {
      for (const configuredBlockMs of [0, 60_000]) {
        const observedBlocks: number[] = [];
        const blocking = gate();
        const executor: CommandExecutor = {
          async executeCommand(...args: CommandArgument[]): Promise<unknown> {
            if (args[0] === "FLOW.CLAIM_DUE") {
              const idx = args.indexOf("BLOCK");
              const blockMs = idx >= 0 ? Number(args[idx + 1]) : -1;
              observedBlocks.push(blockMs);
              blocking.open();
              if (blockMs === 0) {
                await new Promise<void>(() => undefined);
              } else {
                await new Promise((resolve) => setTimeout(resolve, blockMs));
              }
              return [];
            }
            return Buffer.from("OK");
          }
        };
        const workflow = new WorkflowClient(new FerricStoreClient(executor)).workflow({ type: "order" });
        workflow.state("queued", () => undefined, { claimPayload: false, claimRecord: false });
        const worker = workflow.worker({
          abortPollMs: 20,
          batchSize: 10,
          blockMs: configuredBlockMs,
          idleSleepMs: 1,
          leaseRenewal: false,
          refillStrategy
        });
        const running = worker.run();
        await blocking.opened;
        const startedAt = Date.now();
        const result = await worker.drain({ timeoutMs: 250 });
        const elapsedMs = Date.now() - startedAt;
        await running;

        expect(result).toEqual({ released: 0, timedOut: false });
        expect(observedBlocks.length).toBeGreaterThan(0);
        expect(observedBlocks.every((ms) => ms === 20)).toBe(true);
        expect(elapsedMs).toBeLessThan(200);
      }
    }
  );
});

describe("drain racing with in-flight WorkflowContext.advance() and step()", () => {
  function releasedLeases(args: readonly CommandArgument[]): {
    readonly fencing: number;
    readonly id: string;
    readonly lease: string;
    readonly reason: string;
  }[] {
    const reason = text(args[args.indexOf("REASON") + 1]);
    const width = args[1] === "MIXED" ? 4 : 3;
    const raw = args.slice(args.indexOf("ITEMS") + 1);
    const entries: { fencing: number; id: string; lease: string; reason: string }[] = [];
    for (let index = 0; index < raw.length; index += width) {
      const id = text(raw[index]);
      const lease = text(raw[index + width - 2]);
      const fencing = Number(raw[index + width - 1]);
      entries.push({ fencing, id, lease, reason });
    }
    return entries;
  }

  it.each(["advance", "step"] as const)(
    "releases rotated lease without throwing when %s resolves after drain timeout",
    async (mode) => {
      const stepInFlight = gate();
      const finishStep = gate();
      const releases: { fencing: number; id: string; lease: string; reason: string }[] = [];
      const extendLeases: string[] = [];
      let claimed = false;

      const executor: CommandExecutor = {
        async executeCommand(...args: CommandArgument[]): Promise<unknown> {
          if (args[0] === "FLOW.CLAIM_DUE") {
            if (claimed) return [];
            claimed = true;
            return [["wf-1", "tenant", Buffer.from("lease-1"), 1, "step1"]];
          }
          if (args[0] === "FLOW.EXTEND_LEASE") {
            extendLeases.push(text(args[2]));
            return {
              fencing_token: 1,
              id: "wf-1",
              lease_token: Buffer.from("lease-1"),
              partition_key: "tenant",
              run_state: "step1",
              state: "running",
              type: "order",
              version: 1
            };
          }
          if (args[0] === "FLOW.STEP_CONTINUE") {
            stepInFlight.open();
            await finishStep.opened;
            return ["wf-1", "tenant", Buffer.from("lease-2"), 2, "step2"];
          }
          if (args[0] === "FLOW.RELEASE_MANY") {
            const itemsReleased = releasedLeases(args);
            releases.push(...itemsReleased);
            return itemsReleased.map((item) =>
              item.lease === "lease-1"
                ? [Buffer.from("error"), Buffer.from("ERR stale flow lease")]
                : Buffer.from("OK")
            );
          }
          return Buffer.from("OK");
        }
      };

      const workflow = new WorkflowClient(new FerricStoreClient(executor)).workflow({ type: "order" });
      let handlerError: unknown;
      let resolvedLease: string | undefined;
      workflow.state("step1", async (ctx) => {
        try {
          if (mode === "advance") {
            const outcome = await ctx.advance("step2");
            resolvedLease = outcome.job.leaseToken.toString("utf8");
            return outcome;
          }
          const stepped = await ctx.step({
            name: "work",
            run: () => "done",
            toState: "step2"
          });
          resolvedLease = stepped.job.leaseToken.toString("utf8");
          return stepped;
        } catch (error) {
          handlerError = error;
          throw error;
        }
      }, { claimPayload: false, claimRecord: false });

      const worker = workflow.worker({
        ...base,
        leaseMs: 1_000,
        leaseRenewal: true,
        leaseRenewIntervalMs: 15,
        refillStrategy: "continuous"
      });
      const running = worker.run();
      await stepInFlight.opened;

      const drainResult = await worker.drain({ reason: "shutdown", timeoutMs: 20 });
      expect(drainResult).toEqual({ released: 0, timedOut: true });
      expect(releases).toEqual([{ fencing: 1, id: "wf-1", lease: "lease-1", reason: "shutdown" }]);

      finishStep.open();
      await running;
      // Wait briefly to confirm renewal was not restarted on the rotated lease.
      await new Promise((resolve) => setTimeout(resolve, 40));

      expect(handlerError).toBeUndefined();
      expect(resolvedLease).toBe("lease-2");
      expect(releases).toEqual([
        { fencing: 1, id: "wf-1", lease: "lease-1", reason: "shutdown" },
        { fencing: 2, id: "wf-1", lease: "lease-2", reason: "shutdown" }
      ]);
      expect(extendLeases).not.toContain("lease-2");
    }
  );

  it("treats commitFailed resume on a stopped guard as a no-op without masking StaleLeaseError", async () => {
    const stepInFlight = gate();
    const finishStep = gate();
    const releases: { fencing: number; id: string; lease: string; reason: string }[] = [];
    let claimed = false;

    const executor: CommandExecutor = {
      async executeCommand(...args: CommandArgument[]): Promise<unknown> {
        if (args[0] === "FLOW.CLAIM_DUE") {
          if (claimed) return [];
          claimed = true;
          return [["wf-1", "tenant", Buffer.from("lease-1"), 1, "step1"]];
        }
        if (args[0] === "FLOW.STEP_CONTINUE") {
          stepInFlight.open();
          await finishStep.opened;
          throw new Error("ERR stale flow lease");
        }
        if (args[0] === "FLOW.RELEASE_MANY") {
          const itemsReleased = releasedLeases(args);
          releases.push(...itemsReleased);
          return itemsReleased.map(() => Buffer.from("OK"));
        }
        return Buffer.from("OK");
      }
    };

    const workflow = new WorkflowClient(new FerricStoreClient(executor)).workflow({ type: "order" });
    let handlerError: unknown;
    workflow.state("step1", async (ctx) => {
      try {
        return await ctx.advance("step2");
      } catch (error) {
        handlerError = error;
        throw error;
      }
    }, { claimPayload: false, claimRecord: false });

    const worker = workflow.worker({ ...base, refillStrategy: "continuous" });
    const running = worker.run();
    await stepInFlight.opened;

    expect(await worker.drain({ timeoutMs: 20 })).toEqual({ released: 1, timedOut: true });
    finishStep.open();
    await running;

    expect(handlerError).toBeInstanceOf(Error);
    expect((handlerError as Error).message).toMatch(/stale flow lease/u);
    expect((handlerError as Error).message).not.toMatch(/not paused/u);
    expect(releases).toHaveLength(1);
  });
});

describe("queue worker drain completion flushing", () => {
  it("flushes already-finished jobs in QueueCompletionBatcher on continuous drain timeout", async () => {
    const completed: string[] = [];
    const released: string[] = [];
    const completeStarted = gate();
    const allowComplete = gate();
    const stuckHandler = gate();
    const bothStarted = gate();
    let claims = 0;
    let started = 0;
    let fusedCalls = 0;

    const executor: CommandExecutor = {
      async executeCommand(...args: CommandArgument[]): Promise<unknown> {
        if (args[0] === "FLOW.CLAIM_DUE") {
          claims += 1;
          return claims === 1
            ? [
                ["a", "tenant", Buffer.from("lease-a"), 1, "queued"],
                ["b", "tenant", Buffer.from("lease-b"), 1, "queued"]
              ]
            : [];
        }
        if (args[0] === "FLOW.COMPLETE_MANY") {
          completeStarted.open();
          await allowComplete.opened;
          completed.push(...items(args));
          return Buffer.from("OK");
        }
        if (args[0] === "FLOW.RELEASE_MANY") {
          released.push(...items(args));
          return items(args).map(() => Buffer.from("OK"));
        }
        return Buffer.from("OK");
      },
      async executeFusedPipeline(commands: readonly Command[]): Promise<unknown[]> {
        fusedCalls += 1;
        completeStarted.open();
        await allowComplete.opened;
        const first = commands[0];
        if (first != null) completed.push(...items(first));
        return [Buffer.from("OK"), []];
      }
    };

    const worker = new QueueClient(new FerricStoreClient(executor)).queue("email").worker({
      ...base,
      batchSize: 10,
      concurrency: 2,
      refillStrategy: "continuous"
    });
    const running = worker.run(async (job) => {
      started += 1;
      if (started === 2) bothStarted.open();
      if (job.id === "b") await stuckHandler.opened;
    });
    await bothStarted.opened;
    // Timeout immediately before setImmediate partial flush fires and while completion is gated.
    const draining = worker.drain({ timeoutMs: 0 });
    await completeStarted.opened;
    // Drain must wait for the in-flight batcher completion before resolving.
    let settled = false;
    void draining.then(() => {
      settled = true;
    });
    await new Promise((resolve) => setTimeout(resolve, 25));
    expect(settled).toBe(false);

    allowComplete.open();
    expect(await draining).toEqual({ released: 1, timedOut: true });
    expect(completed).toEqual(["a"]);
    expect(released).toEqual(["b"]);
    expect(fusedCalls).toBe(0);

    stuckHandler.open();
    await running;
  });

  it("flushes pendingCompletions on clean drain when completeAsyncDepth > 0 (throughput profile)", async () => {
    const completed: string[] = [];
    const completeStarted = gate();
    const allowComplete = gate();
    let claims = 0;

    const executor: CommandExecutor = {
      async executeCommand(...args: CommandArgument[]): Promise<unknown> {
        if (args[0] === "FLOW.CLAIM_DUE") {
          claims += 1;
          return claims === 1
            ? [
                ["a", "tenant", Buffer.from("lease-a"), 1, "queued"],
                ["b", "tenant", Buffer.from("lease-b"), 1, "queued"]
              ]
            : [];
        }
        if (args[0] === "FLOW.COMPLETE_MANY") {
          completeStarted.open();
          await allowComplete.opened;
          completed.push(...items(args));
          return Buffer.from("OK");
        }
        return Buffer.from("OK");
      }
    };

    const worker = new QueueClient(new FerricStoreClient(executor)).queue("email").worker({
      leaseRenewal: false,
      profile: "throughput"
    });
    const once = await worker.runOnce(() => undefined);
    expect(once.claimed).toBe(2);
    expect(once.completed).toBe(0);
    await completeStarted.opened;

    let drainSettled = false;
    const draining = worker.drain().then((result) => {
      drainSettled = true;
      return result;
    });
    await new Promise((resolve) => setTimeout(resolve, 25));
    expect(drainSettled).toBe(false);
    expect(completed).toEqual([]);

    allowComplete.open();
    expect(await draining).toEqual({ released: 0, timedOut: false });
    expect(completed).toEqual(["a", "b"]);
  });
});

describe("WorkflowWorker.runContinuously stops claiming remaining states when draining or aborted", () => {
  it("stops scanning remaining states once drain() begins", async () => {
    const claimedStates: string[] = [];
    const firstClaimStarted = gate();
    const releaseFirstClaim = gate();

    const executor: CommandExecutor = {
      async executeCommand(...args: CommandArgument[]): Promise<unknown> {
        if (args[0] === "FLOW.CLAIM_DUE") {
          const state = text(args[args.indexOf("STATE") + 1]);
          claimedStates.push(state);
          if (claimedStates.length === 1) {
            firstClaimStarted.open();
            await releaseFirstClaim.opened;
          }
          return [];
        }
        return Buffer.from("OK");
      }
    };

    const workflow = new WorkflowClient(new FerricStoreClient(executor)).workflow({ type: "order" });
    workflow.state("s1", () => undefined, { claimPayload: false, claimRecord: false });
    workflow.state("s2", () => undefined, { claimPayload: false, claimRecord: false });
    workflow.state("s3", () => undefined, { claimPayload: false, claimRecord: false });

    const worker = workflow.worker({
      ...base,
      refillStrategy: "continuous",
      states: ["s1", "s2", "s3"]
    });
    const running = worker.run();
    await firstClaimStarted.opened;

    const draining = worker.drain();
    releaseFirstClaim.open();
    expect(await draining).toEqual({ released: 0, timedOut: false });
    await running;
    expect(claimedStates).toEqual(["s1"]);
  });

  it("stops scanning remaining states once the external signal aborts", async () => {
    const claimedStates: string[] = [];
    const controller = new AbortController();

    const executor: CommandExecutor = {
      async executeCommand(...args: CommandArgument[]): Promise<unknown> {
        if (args[0] === "FLOW.CLAIM_DUE") {
          const state = text(args[args.indexOf("STATE") + 1]);
          claimedStates.push(state);
          controller.abort();
          return [];
        }
        return Buffer.from("OK");
      }
    };

    const workflow = new WorkflowClient(new FerricStoreClient(executor)).workflow({ type: "order" });
    workflow.state("s1", () => undefined, { claimPayload: false, claimRecord: false });
    workflow.state("s2", () => undefined, { claimPayload: false, claimRecord: false });
    workflow.state("s3", () => undefined, { claimPayload: false, claimRecord: false });

    await workflow.worker({
      ...base,
      refillStrategy: "continuous",
      signal: controller.signal,
      states: ["s1", "s2", "s3"]
    }).run();
    expect(claimedStates).toEqual(["s1"]);
  });
});

describe("WorkerDrain.signal caching and zero AbortSignal.any allocation per poll", () => {
  it("caches composed signal per (own, controller) and resets after drain restart", async () => {
    const anySpy = vi.spyOn(AbortSignal, "any");
    const drain = new WorkerDrain(new FerricStoreClient(new Server([])));
    const own = new AbortController();

    const first = drain.signal(own.signal);
    for (let index = 0; index < 10; index += 1) {
      expect(drain.signal(own.signal)).toBe(first);
    }
    expect(anySpy).toHaveBeenCalledTimes(1);
    expect(first.aborted).toBe(false);

    await drain.drain({}, async () => undefined);
    expect(first.aborted).toBe(true);

    // Restarting via track() rotates the internal controller and allocates one fresh signal.
    await drain.track(async () => {
      const restarted = drain.signal(own.signal);
      expect(restarted).not.toBe(first);
      expect(restarted.aborted).toBe(false);
      expect(drain.signal(own.signal)).toBe(restarted);
    }, undefined);
    expect(anySpy).toHaveBeenCalledTimes(2);
  });

  it("does not allocate AbortSignal.any during claimJobs or claimState polls", async () => {
    const anySpy = vi.spyOn(AbortSignal, "any");
    const own = new AbortController();
    const queue = new QueueClient(new FerricStoreClient(new Server([]))).queue("email");
    const qWorker = queue.worker({ ...base, blockMs: 50, signal: own.signal });
    const workflow = new WorkflowClient(new FerricStoreClient(new Server([]))).workflow({ type: "order" });
    workflow.state("queued", () => undefined, { claimPayload: false, claimRecord: false });
    const wWorker = workflow.worker({ ...base, blockMs: 50, signal: own.signal });

    for (let index = 0; index < 5; index += 1) {
      await qWorker.runOnce(() => undefined);
      await wWorker.runOnce();
    }
    expect(anySpy).not.toHaveBeenCalled();
  });
});

describe("continuous drain timeout surfaces QueueCompletionBatcher failures", () => {
  it("surfaces completion failure during continuous drain timeout while still releasing running jobs", async () => {
    const server = new Server([["a", "b"]]);
    server.completeError = new Error("connection lost");
    const worker = queueWorker(server, { batchSize: 10, concurrency: 2, refillStrategy: "continuous" });
    const stuck = gate();
    const started = gate();
    let count = 0;
    const running = worker.run(async (job) => {
      count += 1;
      if (count === 2) started.open();
      if (job.id === "b") await stuck.opened;
    });
    await started.opened;

    await expect(worker.drain({ timeoutMs: 20 })).rejects.toThrow("connection lost");
    expect(server.released).toEqual(["b"]);

    stuck.open();
    await expect(running).rejects.toThrow("connection lost");
  });

  it("surfaces guard-stop lease renewal failure during continuous drain timeout", async () => {
    const released: string[] = [];
    const renewFailed = gate();
    const jobAFinished = gate();
    const stuck = gate();
    let claims = 0;
    const executor: CommandExecutor = {
      async executeCommand(...args: CommandArgument[]): Promise<unknown> {
        if (args[0] === "FLOW.CLAIM_DUE") {
          claims += 1;
          return claims === 1
            ? [
                ["a", "tenant", Buffer.from("lease-a"), 1, "queued"],
                ["b", "tenant", Buffer.from("lease-b"), 1, "queued"]
              ]
            : [];
        }
        if (args[0] === "FLOW.EXTEND_LEASE") {
          if (args[1] === "a") {
            renewFailed.open();
            throw new Error("ERR stale flow lease");
          }
          return Buffer.from("OK");
        }
        if (args[0] === "FLOW.RELEASE_MANY") {
          released.push(...items(args));
          return items(args).map(() => Buffer.from("OK"));
        }
        return Buffer.from("OK");
      }
    };
    const worker = new QueueClient(new FerricStoreClient(executor)).queue("email").worker({
      ...base,
      batchSize: 10,
      concurrency: 2,
      leaseMs: 100,
      leaseRenewal: true,
      leaseRenewIntervalMs: 10,
      refillStrategy: "continuous"
    });
    const running = worker.run(async (job) => {
      if (job.id === "a") {
        await renewFailed.opened;
        await new Promise((resolve) => setTimeout(resolve, 15));
        jobAFinished.open();
        return;
      }
      await stuck.opened;
    });
    await jobAFinished.opened;

    await expect(worker.drain({ timeoutMs: 20 })).rejects.toThrow(/lease renewal failed/u);
    expect(released).toEqual(["b"]);

    stuck.open();
    await expect(running).rejects.toThrow(/lease renewal failed/u);
  });
});

describe("one-shot runOnce / runBatchOnce preserves full blockMs across abortPollMs slices", () => {
  it("loops capped slices until work arrives or full blockMs budget is spent", async () => {
    const blocks: number[] = [];
    const executor: CommandExecutor = {
      async executeCommand(...args: CommandArgument[]): Promise<unknown> {
        if (args[0] === "FLOW.CLAIM_DUE") {
          const blockMs = Number(args[args.indexOf("BLOCK") + 1]);
          blocks.push(blockMs);
          if (blocks.length === 3) {
            return [["a", "tenant", Buffer.from("lease-a"), 1, "queued"]];
          }
          return [];
        }
        return Buffer.from("OK");
      }
    };
    const worker = new QueueClient(new FerricStoreClient(executor)).queue("email").worker({
      ...base,
      abortPollMs: 25,
      blockMs: 90
    });
    const res = await worker.runOnce(() => undefined);
    expect(res).toMatchObject({ claimed: 1, completed: 1 });
    expect(blocks).toEqual([25, 25, 25]);

    // Exhausting full blockMs budget when no jobs arrive slices cleanly to total=70ms.
    blocks.length = 0;
    const emptyExecutor: CommandExecutor = {
      async executeCommand(...args: CommandArgument[]): Promise<unknown> {
        if (args[0] === "FLOW.CLAIM_DUE") {
          blocks.push(Number(args[args.indexOf("BLOCK") + 1]));
          return [];
        }
        return Buffer.from("OK");
      }
    };
    const batchWorker = new QueueClient(new FerricStoreClient(emptyExecutor)).queue("email").worker({
      ...base,
      abortPollMs: 25,
      blockMs: 70
    });
    const emptyBatch = await batchWorker.runBatchOnce(() => undefined);
    expect(emptyBatch.claimed).toBe(0);
    expect(blocks).toEqual([25, 25, 20]);

    // WorkflowWorker.runOnce also slices across full blockMs budget.
    blocks.length = 0;
    let wfCalls = 0;
    const wfExecutor: CommandExecutor = {
      async executeCommand(...args: CommandArgument[]): Promise<unknown> {
        if (args[0] === "FLOW.CLAIM_DUE") {
          wfCalls += 1;
          blocks.push(Number(args[args.indexOf("BLOCK") + 1]));
          return wfCalls === 3 ? [["wf-1", "tenant", Buffer.from("lease-1"), 1, "queued"]] : [];
        }
        return Buffer.from("OK");
      }
    };
    const workflow = new WorkflowClient(new FerricStoreClient(wfExecutor)).workflow({ type: "order" });
    workflow.state("queued", () => undefined, { claimPayload: false, claimRecord: false });
    const wfResult = await workflow.worker({ ...base, abortPollMs: 25, blockMs: 90 }).runOnce();
    expect(wfResult).toMatchObject({ applied: 1, claimed: 1 });
    expect(blocks).toEqual([25, 25, 25]);
  });

  it("loops indefinitely for one-shot blockMs=0 and still wakes promptly on drain()", async () => {
    for (const kind of ["queue", "workflow"] as const) {
      let slices = 0;
      const twoSlices = gate();
      const executor: CommandExecutor = {
        async executeCommand(...args: CommandArgument[]): Promise<unknown> {
          if (args[0] === "FLOW.CLAIM_DUE") {
            const blockMs = Number(args[args.indexOf("BLOCK") + 1]);
            expect(blockMs).toBe(20);
            slices += 1;
            if (slices === 2) twoSlices.open();
            await new Promise((resolve) => setTimeout(resolve, blockMs));
            return [];
          }
          return Buffer.from("OK");
        }
      };

      if (kind === "queue") {
        const worker = new QueueClient(new FerricStoreClient(executor)).queue("email").worker({
          ...base,
          abortPollMs: 20,
          blockMs: 0
        });
        const running = worker.runOnce(() => undefined);
        await twoSlices.opened;
        const drainResult = await worker.drain({ timeoutMs: 250 });
        expect(drainResult).toEqual({ released: 0, timedOut: false });
        expect((await running).claimed).toBe(0);
        expect(slices).toBeGreaterThanOrEqual(2);
      } else {
        const workflow = new WorkflowClient(new FerricStoreClient(executor)).workflow({ type: "order" });
        workflow.state("queued", () => undefined, { claimPayload: false, claimRecord: false });
        const worker = workflow.worker({ ...base, abortPollMs: 20, blockMs: 0 });
        const running = worker.runOnce();
        await twoSlices.opened;
        const drainResult = await worker.drain({ timeoutMs: 250 });
        expect(drainResult).toEqual({ released: 0, timedOut: false });
        expect((await running).claimed).toBe(0);
        expect(slices).toBeGreaterThanOrEqual(2);
      }
    }
  });
});

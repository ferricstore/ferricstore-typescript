import { afterEach, describe, expect, it, vi } from "vitest";
import { FerricStoreClient, QueueClient, WorkflowClient } from "../src/index.js";
import type { CommandExecutor } from "../src/adapters.js";
import type { CommandArgument } from "../src/internal.js";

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
  return typeof value === "string" ? value : "";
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

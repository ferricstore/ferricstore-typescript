import { describe, expect, it } from "vitest";

import {
  ConnectionClosedError,
  FerricStoreClient,
  InvalidCommandError,
  QueueClient,
  QueueCompletionError
} from "../src/index.js";
import { QueueCompletionBatcher } from "../src/queue-completion-batcher.js";
import { LeaseRenewalGuard } from "../src/worker-lease-guard.js";
import type { CommandExecutor } from "../src/adapters.js";
import type { CommandArgument } from "../src/internal.js";

describe("Queue asynchronous completion errors", () => {
  it("reports successful completions when a later completion fails", async () => {
    const failure = new Error("second completion failed");
    let completionCalls = 0;
    const executor: CommandExecutor = {
      async executeCommand(...args: CommandArgument[]): Promise<unknown> {
        if (args[0] === "FLOW.CLAIM_DUE") {
          return [
            ["email-1", "tenant-a", Buffer.from("lease-1"), 1],
            ["email-2", "tenant-a", Buffer.from("lease-2"), 2]
          ];
        }
        if (args[0] === "FLOW.COMPLETE_MANY") {
          completionCalls += 1;
          if (completionCalls === 2) throw failure;
        }
        return Buffer.from("OK");
      }
    };
    const queue = new QueueClient(new FerricStoreClient(executor)).queue("email");
    const worker = queue.worker({
      batchSize: 1,
      claimPayload: false,
      completeAsyncDepth: 2,
      leaseRenewal: false,
      worker: "worker-1"
    });

    await expect(worker.runBatchOnce(() => undefined)).resolves.toMatchObject({ completed: 0 });
    let caught: unknown;
    try {
      await worker.flush();
    } catch (error) {
      caught = error;
    }

    expect(caught).toBeInstanceOf(QueueCompletionError);
    expect(caught).toMatchObject({ cause: failure, completed: 1 });
    await expect(worker.flush()).resolves.toBe(0);
  });

  it("drains later successes before reporting an earlier failure", async () => {
    const failure = new Error("first completion failed");
    let completionCalls = 0;
    const executor: CommandExecutor = {
      async executeCommand(...args: CommandArgument[]): Promise<unknown> {
        if (args[0] === "FLOW.CLAIM_DUE") {
          return [
            ["email-1", "tenant-a", Buffer.from("lease-1"), 1],
            ["email-2", "tenant-a", Buffer.from("lease-2"), 2]
          ];
        }
        if (args[0] === "FLOW.COMPLETE_MANY") {
          completionCalls += 1;
          if (completionCalls === 1) throw failure;
        }
        return Buffer.from("OK");
      }
    };
    const queue = new QueueClient(new FerricStoreClient(executor)).queue("email");
    const worker = queue.worker({
      batchSize: 1,
      claimPayload: false,
      completeAsyncDepth: 2,
      leaseRenewal: false,
      worker: "worker-1"
    });

    await expect(worker.runBatchOnce(() => undefined)).resolves.toMatchObject({ completed: 0 });
    await expect(worker.flush()).rejects.toMatchObject({ cause: failure, completed: 1 });
    await expect(worker.flush()).resolves.toBe(0);
  });

  it("QueueCompletionBatcher.flush(true) surfaces a later non-transient error after an earlier transient error", async () => {
    const transient = new ConnectionClosedError("possibly_sent");
    const permanent = new InvalidCommandError("ERR bad completion");
    let calls = 0;
    const executor: CommandExecutor = {
      async executeCommand(...args: CommandArgument[]): Promise<unknown> {
        if (args[0] === "FLOW.COMPLETE_MANY") {
          calls += 1;
          throw calls === 1 ? transient : permanent;
        }
        return Buffer.from("OK");
      }
    };
    const client = new FerricStoreClient(executor);
    const queue = new QueueClient(client).queue("email");
    const batcher = new QueueCompletionBatcher(queue, {
      batchSize: 1,
      fuseCompleteClaim: false,
      leaseRenewal: false,
      worker: "worker-1"
    });
    const guard1 = new LeaseRenewalGuard(client, {
      fencingToken: 1,
      id: "email-1",
      leaseToken: Buffer.from("lease-1"),
      partitionKey: "tenant-a",
      state: "running"
    }, 30_000, { leaseRenewal: false });
    const guard2 = new LeaseRenewalGuard(client, {
      fencingToken: 2,
      id: "email-2",
      leaseToken: Buffer.from("lease-2"),
      partitionKey: "tenant-a",
      state: "running"
    }, 30_000, { leaseRenewal: false });

    await expect(batcher.complete(guard1)).rejects.toBe(transient);
    await expect(batcher.complete(guard2)).rejects.toBe(permanent);
    await expect(batcher.flush(true)).rejects.toBe(permanent);
  });
});

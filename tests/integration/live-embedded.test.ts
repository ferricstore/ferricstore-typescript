import { mkdtemp } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it } from "vitest";

import { FerricStoreClient, JsonCodec, QueueClient, WorkflowClient, complete, transition } from "../../src/index.js";

// Runs a real ferricstore2 binary: set FERRICSTORE_BINARY to one.
const binary = process.env.FERRICSTORE_BINARY;

describe.skipIf(binary == null || binary === "")("an embedded ferricstore2 node", () => {
  it("runs queues and workflows, stops with the client, and keeps its data across restarts", async () => {
    const dataDir = await mkdtemp(join(tmpdir(), "ferricstore-embedded-live-"));
    const payload = { text: "x".repeat(200_000) };

    const first = await FerricStoreClient.embedded({ codec: new JsonCodec(), dataDir });
    try {
      const queue = new QueueClient(first).queue("embedded-documents");
      await queue.enqueue("doc-1", { payload });
      const seen: unknown[] = [];
      for (let round = 0; round < 10 && seen.length === 0; round += 1) {
        await queue.worker({ worker: "embedded-worker" }).runOnce(async (job) => {
          seen.push(job.payload);
          return { words: 1 };
        });
      }
      expect(seen).toEqual([payload]);

      const flow = new WorkflowClient(first).workflow({ initialState: "received", type: "embedded-flow" });
      flow.state("received", async () => transition("done"));
      flow.state("done", async (ctx) => complete({ result: { bytes: JSON.stringify(ctx.payload).length } }));
      await flow.start("flow-1", { payload });
      for (let round = 0; round < 10; round += 1) {
        await flow.worker({ states: ["received", "done"], worker: "embedded-flow-worker" }).runOnce();
        if ((await first.get("flow-1"))?.state === "completed") break;
      }
      expect((await first.get("flow-1", { full: true }))?.result).toEqual({ bytes: JSON.stringify(payload).length });
    } finally {
      await first.close();
    }

    // A node still running would hold the data directory, and this one would time out.
    const second = await FerricStoreClient.embedded({ codec: new JsonCodec(), dataDir });
    try {
      expect((await second.get("doc-1"))?.state).toBe("completed");
      expect((await second.get("flow-1"))?.state).toBe("completed");
    } finally {
      await second.close();
    }
  }, 60_000);
});

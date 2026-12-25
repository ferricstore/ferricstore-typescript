import { describe, expect, it } from "vitest";

import { JsonCodec, QueueClient, WorkflowClient, complete, transition } from "../../src/index.js";
import { integrationClient, suffix } from "./live-support.js";

/** Above the 64 KiB a read returns inline. */
const big = (marker: string): { marker: string; text: string } => ({ marker, text: "x".repeat(200_000) });

describe("payloads above the inline limit against a live server", () => {
  it("a queue worker gets the whole payload, small or big, in each batch", async () => {
    const flow = await integrationClient({ codec: new JsonCodec() });
    try {
      const run = suffix();
      const queue = new QueueClient(flow).queue(`big-queue-${run}`);
      const sent = new Map<string, unknown>([
        [`small-${run}`, { marker: "small", text: "x" }],
        [`big-a-${run}`, big("a")],
        [`big-b-${run}`, big("b")]
      ]);
      for (const [id, payload] of sent) await queue.enqueue(id, { payload });

      const seen = new Map<string, unknown>();
      for (let attempt = 0; attempt < 10 && seen.size < sent.size; attempt += 1) {
        await queue.worker({ batchSize: 2, worker: `big-worker-${run}` }).runOnce(async (job) => {
          seen.set(job.id, job.payload);
          return { ok: true };
        });
      }

      expect(seen).toEqual(sent);
    } finally {
      await flow.close();
    }
  });

  it("a workflow's handlers get the whole payload in every state", async () => {
    const flow = await integrationClient({ codec: new JsonCodec() });
    try {
      const run = suffix();
      const payload = big("workflow");
      const seen: Record<string, unknown> = {};
      const workflow = new WorkflowClient(flow).workflow({ initialState: "received", type: `big-flow-${run}` });
      workflow.state("received", async (ctx) => {
        seen.received = ctx.payload;
        return transition("stored");
      });
      workflow.state("stored", async (ctx) => {
        seen.stored = ctx.payload;
        return complete({ result: { ok: true } });
      });
      await workflow.start(`doc-${run}`, { payload });

      const worker = workflow.worker({ states: ["received", "stored"], worker: `big-flow-worker-${run}` });
      for (let attempt = 0; attempt < 10 && Object.keys(seen).length < 2; attempt += 1) {
        await worker.runOnce();
      }

      expect(seen).toEqual({ received: payload, stored: payload });
    } finally {
      await flow.close();
    }
  });

  it("get() reports a big payload's reference and size, and valueMGet() reads it", async () => {
    const flow = await integrationClient({ codec: new JsonCodec() });
    try {
      const run = suffix();
      const payload = big("get");
      const queue = new QueueClient(flow).queue(`big-get-${run}`);
      await queue.enqueue(`doc-${run}`, { payload });

      const record = await flow.get(`doc-${run}`, { payload: true });

      expect(record).toMatchObject({ payloadOmitted: true });
      expect(record?.payload).toBeUndefined();
      expect(record?.payloadSize).toBeGreaterThan(200_000);
      const [read] = await flow.valueMGet([record?.payloadRef ?? ""]);
      expect(read).toEqual(payload);
    } finally {
      await flow.close();
    }
  });

  it("a step that was done before gives its whole result", async () => {
    const flow = await integrationClient({ codec: new JsonCodec() });
    try {
      const type = `big-step-${suffix()}`;
      const report = big("report");
      await new QueueClient(flow).queue(type).enqueue(`${type}-1`, { payload: "a topic" });
      const [job] = await flow.claimDue(type, { state: "queued", worker: "big-step-worker" });
      if (job == null) throw new Error("expected a claim");

      const written = await flow.step(job, { name: "write", run: () => report, toState: "written" });
      const again = await flow.step(written.job, {
        name: "write",
        run: () => { throw new Error("the step ran again"); },
        toState: "written"
      });

      expect(again.result).toEqual(report);
    } finally {
      await flow.close();
    }
  });
});

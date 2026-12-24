// A document waits for a person. No worker is busy with it meanwhile; the signal
// brings the decision along and moves the Flow to the state that has a function.
import { FerricStoreClient, JsonCodec, WorkflowClient, complete } from "../src/index.js";

const flow = await FerricStoreClient.fromUrl(process.env.FERRICSTORE_URL ?? "ferric://127.0.0.1:6388", {
  codec: new JsonCodec()
});

const review = new WorkflowClient(flow).workflow({
  initialState: "pending_review",
  type: "document_review",
  worker: "review-worker-1"
});

review.state(
  "approved",
  async (ctx) => {
    return complete({
      result: {
        approvedBy: await ctx.value("approvedBy"),
        approvedAt: await ctx.value("approvedAt")
      }
    });
  },
  { claimValues: ["approvedBy", "approvedAt"] }
);

await review.start("review-1", {
  idempotent: true,
  payload: { documentId: "doc-1" }
});

await review.signal("review-1", {
  ifState: "pending_review",
  signal: "approve",
  transitionTo: "approved",
  values: {
    approvedAt: new Date().toISOString(),
    approvedBy: "user-1"
  }
});

await review.worker({ batchSize: 10 }).runOnce();
console.log((await review.get("review-1", { payload: true }))?.result);

await flow.close();

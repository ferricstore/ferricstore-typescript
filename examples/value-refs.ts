// One value, many Flows: store a customer's profile once, and give each Flow of
// this customer a reference to it in place of a copy. The value and the Flows
// must be in the same partition.
import { FerricStoreClient, JsonCodec, WorkflowClient, complete } from "../src/index.js";

const flow = await FerricStoreClient.fromUrl(process.env.FERRICSTORE_URL ?? "ferric://127.0.0.1:6388", {
  codec: new JsonCodec()
});

const partitionKey = "user-1";

const { ref } = await flow.valuePut(
  {
    plan: "enterprise",
    userId: "user-1"
  },
  { partitionKey, ttlMs: 3_600_000 }
) as { ref: Buffer };

const account = new WorkflowClient(flow).workflow({
  initialState: "hydrate",
  type: "account"
});

account.state("hydrate", async (ctx) => {
  const profile = (await ctx.value("profile")) as { plan?: string; userId?: string } | undefined;
  return complete({
    result: {
      plan: profile?.plan,
      userId: profile?.userId
    }
  });
});

await account.start("account-1", {
  idempotent: true,
  partitionKey,
  valueRefs: { profile: String(ref) }
});

await account.worker({ batchSize: 10, partitionKey }).runOnce();
console.log((await account.get("account-1", { partitionKey, payload: true }))?.result);

await flow.close();

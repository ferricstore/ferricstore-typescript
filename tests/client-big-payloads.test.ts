import { describe, expect, it } from "vitest";

import { FerricStoreClient, JsonCodec } from "../src/index.js";
import type { CommandExecutor } from "../src/adapters.js";

const json = (value: unknown): Buffer => Buffer.from(JSON.stringify(value));

/** A claimed record; a big payload comes as a reference and its size, as servers send it. */
function claimed(id: string, payload: { readonly inline?: unknown; readonly ref?: string; readonly size?: number }): Map<unknown, unknown> {
  const record = new Map<unknown, unknown>([
    ["id", id],
    ["type", "doc"],
    ["state", "running"],
    ["lease_token", Buffer.from(`lease-${id}`)],
    ["fencing_token", 1],
    ["version", 2]
  ]);
  if (payload.inline !== undefined) record.set("payload", json(payload.inline));
  if (payload.ref != null) {
    record.set("payload_ref", Buffer.from(payload.ref));
    record.set("payload_size", payload.size);
    if (payload.inline === undefined) record.set("payload_omitted", true);
  }
  return record;
}

function server(claim: unknown[], values: Record<string, unknown>): { executor: CommandExecutor; commands: unknown[][] } {
  const commands: unknown[][] = [];
  const executor: CommandExecutor = {
    async executeCommand(...args): Promise<unknown> {
      commands.push(args);
      if (args[0] === "FLOW.CLAIM_DUE" || args[0] === "FLOW.START_AND_CLAIM") return claim.length === 1 && args[0] === "FLOW.START_AND_CLAIM" ? claim[0] : claim;
      if (args[0] === "FLOW.VALUE.MGET") {
        const end = args.indexOf("MAX_BYTES");
        const refs = args.slice(1, end < 0 ? undefined : end);
        return refs.map((ref) => (typeof ref === "string" && ref in values ? json(values[ref]) : null));
      }
      throw new Error(`unexpected command ${JSON.stringify(args[0])}`);
    }
  };
  return { executor, commands };
}

describe("payloads above the inline limit", () => {
  it("a claim fills every omitted payload with one FLOW.VALUE.MGET up to the largest size", async () => {
    const big = { text: "b".repeat(70_000) };
    const bigger = { text: "c".repeat(200_000) };
    const { executor, commands } = server(
      [
        claimed("small", { inline: { text: "a" }, ref: "ref-small", size: 12 }),
        claimed("big", { ref: "ref-big", size: 70_012 }),
        claimed("bigger", { ref: "ref-bigger", size: 200_012 })
      ],
      { "ref-big": big, "ref-bigger": bigger }
    );
    const client = new FerricStoreClient(executor, { codec: new JsonCodec() });

    const records = await client.claimDue("doc", { payload: true, worker: "w" });

    expect(records.map((record) => record.payload)).toEqual([{ text: "a" }, big, bigger]);
    const reads = commands.filter((args) => args[0] === "FLOW.VALUE.MGET");
    expect(reads).toEqual([["FLOW.VALUE.MGET", "ref-big", "ref-bigger", "MAX_BYTES", 200_012]]);
  });

  it("a claim capped with payloadMaxBytes keeps the omission and reports the reference", async () => {
    const { executor, commands } = server([claimed("big", { ref: "ref-big", size: 70_012 })], {});
    const client = new FerricStoreClient(executor, { codec: new JsonCodec() });

    const [record] = await client.claimDue("doc", { payloadMaxBytes: 1_000, worker: "w" });

    expect(record).toMatchObject({ payloadOmitted: true, payloadRef: "ref-big", payloadSize: 70_012 });
    expect(record?.payload).toBeUndefined();
    expect(commands.some((args) => args[0] === "FLOW.VALUE.MGET")).toBe(false);
  });

  it("a claim without big payloads sends no extra request", async () => {
    const { executor, commands } = server([claimed("small", { inline: { text: "a" }, ref: "ref-small", size: 12 })], {});
    const client = new FerricStoreClient(executor, { codec: new JsonCodec() });

    await client.claimDue("doc", { payload: true, worker: "w" });

    expect(commands.map((args) => args[0])).toEqual(["FLOW.CLAIM_DUE"]);
  });

  it("startAndClaim gives back the payload its caller sent when the record left it out", async () => {
    const payload = { text: "d".repeat(100_000) };
    const { executor, commands } = server([claimed("started", { ref: "ref-started", size: 100_012 })], {});
    const client = new FerricStoreClient(executor, { codec: new JsonCodec() });

    const record = await client.startAndClaim("started", {
      initialState: "created",
      leaseMs: 1_000,
      payload,
      type: "doc",
      worker: "w"
    });

    expect(record.payload).toEqual(payload);
    expect(commands.map((args) => args[0])).toEqual(["FLOW.START_AND_CLAIM"]);
  });

  it("never assigns a FLOW.VALUE.MGET omission sentinel object onto record.payload", async () => {
    const sentinel = { ref: "ref-big", value_omitted: true, value_size: 70_012 };
    const executor: CommandExecutor = {
      async executeCommand(...args): Promise<unknown> {
        if (args[0] === "FLOW.CLAIM_DUE") return [claimed("big", { ref: "ref-big", size: 70_012 })];
        if (args[0] === "FLOW.VALUE.MGET") return [sentinel];
        throw new Error(`unexpected command ${JSON.stringify(args[0])}`);
      }
    };
    const client = new FerricStoreClient(executor, { codec: new JsonCodec() });

    const [record] = await client.claimDue("doc", { payload: true, worker: "w" });

    expect(record).toMatchObject({ payloadOmitted: true, payloadRef: "ref-big", payloadSize: 70_012 });
    expect(record?.payload).toBeUndefined();
  });
});

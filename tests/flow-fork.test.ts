import { describe, expect, it } from "vitest";
import { COMMAND_OPCODES, OPCODES, buildProtocolCommand } from "../src/protocol.js";
import {
  flowForkArgs,
  flowForkCancelResult,
  flowForkGroup,
  flowForkResult
} from "../src/flow-fork.js";

describe("Flow fork", () => {
  it("numbers the fork commands like the server", () => {
    expect(COMMAND_OPCODES["FLOW.FORK"]).toBe(0x0259);
    expect(COMMAND_OPCODES["FLOW.FORK.GET"]).toBe(0x025a);
    expect(COMMAND_OPCODES["FLOW.FORK.CANCEL"]).toBe(0x025b);
  });

  it("sends FLOW.FORK as a command routed by the source", () => {
    const args = flowForkArgs("page-1270", {
      toEvent: "1764885720000-42",
      group: "bench-lettering",
      arm: "a",
      count: 5,
      partitionKey: "realm-7",
      expectedVersion: 47,
      ttlMs: 604_800_000,
      attributes: { code: "v41" },
      nowMs: 3000
    });

    expect(args).toEqual([
      "FLOW.FORK", "page-1270", "TO_EVENT", "1764885720000-42", "GROUP", "bench-lettering",
      "ARM", "a", "COUNT", 5, "PARTITION", "realm-7", "EXPECTED_VERSION", 47,
      "TTL_MS", 604_800_000, "ATTRIBUTE", "code", "v41", "NOW", 3000
    ]);
    expect(buildProtocolCommand(args)).toMatchObject({
      opcode: OPCODES.commandExec,
      payload: { command: "FLOW.FORK", args: args.slice(1) }
    });
  });

  it("claims a fork arm through the full claim payload, never the compact one", () => {
    const command = buildProtocolCommand([
      "FLOW.CLAIM_DUE", "comic_page", "STATE", "lettering", "WORKER", "bench-v42", "LEASE_MS", 30000,
      "LIMIT", 5, "RETURN", "JOBS_COMPACT", "FORK_GROUP", "bench-lettering", "ARM", "b"
    ]);

    expect(command).toMatchObject({
      opcode: OPCODES.flowClaimDue,
      payload: { type: "comic_page", fork_group: "bench-lettering", fork_arm: "b" }
    });
  });

  it("reads fork replies", () => {
    expect(flowForkResult({
      ids: ["p~g~a~0"], type: "page#fork:g:a", partition_key: "__flow_fork__:g", group: "g", arm: "a",
      source_id: "p", event_id: "1-2"
    })).toEqual({
      ids: ["p~g~a~0"], type: "page#fork:g:a", partitionKey: "__flow_fork__:g", group: "g", arm: "a",
      sourceId: "p", eventId: "1-2"
    });

    expect(flowForkGroup({
      group: "g",
      partition_key: "__flow_fork__:g",
      arms: {
        a: {
          type: "page#fork:g:a",
          counts: { completed: 1 },
          runs: [{ id: "p~g~a~0", state: "completed", version: 4, attempts: 1, updated_at_ms: 9 }]
        }
      }
    })).toEqual({
      group: "g",
      partitionKey: "__flow_fork__:g",
      arms: {
        a: {
          type: "page#fork:g:a",
          counts: { completed: 1 },
          runs: [{ id: "p~g~a~0", state: "completed", version: 4, attempts: 1, updatedAtMs: 9 }]
        }
      }
    });

    expect(flowForkCancelResult({ group: "g", cancelled: ["p~g~a~0"], already_terminal: 2, failed: [] }))
      .toEqual({ group: "g", cancelled: ["p~g~a~0"], alreadyTerminal: 2, failed: [] });
  });
});

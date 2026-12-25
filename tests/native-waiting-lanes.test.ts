import type { AddressInfo } from "node:net";
import { expect, test } from "vitest";
import { NativeAdapter } from "../src/adapters.js";
import { buildProtocolCommand, OPCODES } from "../src/protocol.js";
import { FIRST_WAITING_LANE, NativeRequestScheduler } from "../src/native-request-scheduler.js";
import { commandExecName, startCountingServer, v010Startup } from "./adapter-test-support.js";

test("a command that waits at the server gets a lane of its own", async () => {
  const lanes: { readonly laneId: number; readonly name: string | undefined }[] = [];
  const server = await startCountingServer((request) => {
    if (request.opcode === OPCODES.startup) return v010Startup();
    if (request.opcode >= OPCODES.commandExec) lanes.push({ laneId: request.laneId, name: commandExecName(request) });
    return "OK";
  }, { fragmentResponses: false });
  const adapter = await NativeAdapter.fromUrl(`ferric://127.0.0.1:${(server.address() as AddressInfo).port}`);

  const wait = async (key: string): Promise<unknown> => await adapter.executeCommand("BLPOP", key, 1);
  await Promise.all([wait("a"), wait("b"), ...Array.from({ length: 16 }, async () => await adapter.executeCommand("LLEN", "a"))]);
  await wait("c");
  await adapter.close();

  const waiting = lanes.filter(({ name }) => name === "BLPOP").map(({ laneId }) => laneId);
  const others = lanes.filter(({ name }) => name !== "BLPOP").map(({ laneId }) => laneId);
  expect(waiting.slice(0, 2).sort()).toEqual([FIRST_WAITING_LANE, FIRST_WAITING_LANE + 1]);
  expect(waiting[2]).toBeLessThan(FIRST_WAITING_LANE + 2); // used again
  expect(Math.max(...others)).toBeLessThan(FIRST_WAITING_LANE);
});

test("a claim that waits gets one too, and a server with few lanes is not asked for more", () => {
  const scheduler = new NativeRequestScheduler();
  const claim = (block: number) => buildProtocolCommand([
    "FLOW.CLAIM_DUE", "email", "STATE", "queued", "WORKER", "w1", "LEASE_MS", 1_000, "LIMIT", 1, "BLOCK", block
  ]);
  scheduler.limitLanes(4);

  expect(scheduler.takeWaitingLane(claim(0))).toBeUndefined();
  const first = scheduler.takeWaitingLane(claim(500));
  const second = scheduler.takeWaitingLane(claim(500));
  expect([first, second]).toEqual([FIRST_WAITING_LANE, FIRST_WAITING_LANE + 1]);
  expect(scheduler.takeWaitingLane(claim(500))).toBeUndefined();
  scheduler.giveBackWaitingLane(FIRST_WAITING_LANE);
  expect(scheduler.takeWaitingLane(claim(500))).toBe(FIRST_WAITING_LANE);
});

test("BLOCK 0 waits without end for a list and not at all for a claim", () => {
  expect(buildProtocolCommand(["BLPOP", "a", 0]).serverBlockMs).toBe(0);
  for (const returned of [[], ["RETURN", "JOBS_COMPACT"]]) {
    expect(buildProtocolCommand([
      "FLOW.CLAIM_DUE", "email", "STATE", "queued", "WORKER", "w1", "LEASE_MS", 1_000, "LIMIT", 1, "BLOCK", 0, ...returned
    ]).serverBlockMs).toBeUndefined();
  }
});

import type { AddressInfo, Socket } from "node:net";
import { expect, test } from "vitest";
import { NativeAdapter } from "../src/adapters.js";
import { RequestTimeoutError } from "../src/errors.js";
import { buildProtocolCommand, OPCODES } from "../src/protocol.js";
import { FIRST_WAITING_LANE, NativeRequestScheduler } from "../src/native-request-scheduler.js";
import {
  NO_RESPONSE,
  commandExecName,
  responseFrame,
  startCountingServer,
  v010Startup,
  type TestRequest
} from "./adapter-test-support.js";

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

test("does not reuse a waiting lane while a timed-out request is still pending at the server", async () => {
  const claimLanes: number[] = [];
  let heldFirst: { readonly request: TestRequest; readonly socket: Socket } | undefined;
  const server = await startCountingServer((request, socket) => {
    if (request.opcode === OPCODES.startup) return v010Startup();
    if (request.opcode === OPCODES.flowClaimDue || commandExecName(request) === "FLOW.CLAIM_DUE") {
      claimLanes.push(request.laneId);
      if (claimLanes.length === 1) {
        heldFirst = { request, socket };
        return NO_RESPONSE;
      }
      return [];
    }
    return "OK";
  }, { fragmentResponses: false });
  const adapter = await NativeAdapter.fromUrl(
    `ferric://127.0.0.1:${(server.address() as AddressInfo).port}`,
    { timeoutMs: 40 }
  );
  const blockingClaim = [
    "FLOW.CLAIM_DUE", "email", "STATE", "queued", "WORKER", "w1", "LEASE_MS", 1_000, "LIMIT", 1, "BLOCK", 10
  ] as const;

  try {
    await expect(adapter.executeCommand(...blockingClaim)).rejects.toBeInstanceOf(RequestTimeoutError);
    // The first request is still pending at the server on FIRST_WAITING_LANE; the next must NOT reuse it.
    await expect(adapter.executeCommand(...blockingClaim)).resolves.toEqual([]);
    expect(claimLanes).toEqual([FIRST_WAITING_LANE, FIRST_WAITING_LANE + 1]);

    // Once the server finishes the timed-out request, its waiting lane becomes reusable again.
    if (heldFirst == null) throw new Error("expected held request");
    heldFirst.socket.write(
      responseFrame(heldFirst.request.opcode, heldFirst.request.laneId, heldFirst.request.requestId, [])
    );
    await new Promise((resolve) => setTimeout(resolve, 15));

    await expect(adapter.executeCommand(...blockingClaim)).resolves.toEqual([]);
    expect(claimLanes[2]).toBeLessThan(FIRST_WAITING_LANE + 2);
  } finally {
    await adapter.close();
  }
});

test("never exceeds the server's max_lanes_per_connection across automatic and waiting lanes", async () => {
  const observedDataLanes = new Set<number>();
  const blockingClaimLanes: number[] = [];
  const server = await startCountingServer((request) => {
    if (request.opcode === OPCODES.startup) {
      return v010Startup({ multiplexing: { max_lanes_per_connection: 4 } });
    }
    if (request.opcode >= OPCODES.commandExec) observedDataLanes.add(request.laneId);
    if (request.opcode === OPCODES.flowClaimDue || commandExecName(request) === "FLOW.CLAIM_DUE") {
      blockingClaimLanes.push(request.laneId);
      return [];
    }
    return "OK";
  }, { fragmentResponses: false });
  const adapter = await NativeAdapter.fromUrl(
    `ferric://127.0.0.1:${(server.address() as AddressInfo).port}`,
    { protocolLanes: 8 }
  );

  try {
    await Promise.all([
      ...Array.from({ length: 8 }, async (_, i) => await adapter.executeCommand("GET", `k-${i}`)),
      adapter.executeCommand(
        "FLOW.CLAIM_DUE", "email", "STATE", "queued", "WORKER", "w1", "LEASE_MS", 1_000, "LIMIT", 1, "BLOCK", 10
      ),
      adapter.executeCommand(
        "FLOW.CLAIM_DUE", "email", "STATE", "queued", "WORKER", "w2", "LEASE_MS", 1_000, "LIMIT", 1, "BLOCK", 10
      )
    ]);
    expect(observedDataLanes.size).toBeLessThanOrEqual(4);
    expect(blockingClaimLanes.sort()).toEqual([FIRST_WAITING_LANE, FIRST_WAITING_LANE + 1]);
  } finally {
    await adapter.close();
  }

  // With max_lanes_per_connection: 2, 1 lane is reserved for waiting commands and 1 for data.
  const twoLanes = new Set<number>();
  const twoBlocking: number[] = [];
  const smallServer = await startCountingServer((request) => {
    if (request.opcode === OPCODES.startup) {
      return v010Startup({ multiplexing: { max_lanes_per_connection: 2 } });
    }
    if (request.opcode >= OPCODES.commandExec) twoLanes.add(request.laneId);
    if (request.opcode === OPCODES.flowClaimDue || commandExecName(request) === "FLOW.CLAIM_DUE") {
      twoBlocking.push(request.laneId);
      return [];
    }
    return "OK";
  }, { fragmentResponses: false });
  const smallAdapter = await NativeAdapter.fromUrl(
    `ferric://127.0.0.1:${(smallServer.address() as AddressInfo).port}`,
    { protocolLanes: 8 }
  );
  try {
    await Promise.all([
      smallAdapter.executeCommand("GET", "k-1"),
      smallAdapter.executeCommand("GET", "k-2"),
      smallAdapter.executeCommand(
        "FLOW.CLAIM_DUE", "email", "STATE", "queued", "WORKER", "w1", "LEASE_MS", 1_000, "LIMIT", 1, "BLOCK", 10
      )
    ]);
    expect(twoLanes.size).toBeLessThanOrEqual(2);
    expect(twoBlocking).toEqual([FIRST_WAITING_LANE]);
  } finally {
    await smallAdapter.close();
  }

  const scheduler = new NativeRequestScheduler();
  const claim = buildProtocolCommand([
    "FLOW.CLAIM_DUE", "email", "STATE", "queued", "WORKER", "w1", "LEASE_MS", 1_000, "LIMIT", 1, "BLOCK", 500
  ]);
  scheduler.limitLanes(10, 8);
  expect([
    scheduler.takeWaitingLane(claim),
    scheduler.takeWaitingLane(claim),
    scheduler.takeWaitingLane(claim)
  ]).toEqual([FIRST_WAITING_LANE, FIRST_WAITING_LANE + 1, undefined]);
});

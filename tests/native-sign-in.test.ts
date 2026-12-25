import type { AddressInfo } from "node:net";
import { expect, test } from "vitest";
import { NativeAdapter } from "../src/adapters.js";
import { field } from "../src/internal.js";
import { OPCODES } from "../src/protocol.js";
import { startCountingServer, v010Startup } from "./adapter-test-support.js";

type Requests = { readonly opcode: number; readonly payload: unknown }[];

async function signInServer(events: readonly string[] | undefined): Promise<{ requests: Requests; url: string }> {
  const requests: Requests = [];
  const server = await startCountingServer((request) => {
    requests.push({ opcode: request.opcode, payload: request.payload });
    if (request.opcode === OPCODES.startup) {
      return v010Startup({ auth_required: true, capabilities: events == null ? {} : { events: [...events] } });
    }
    return "OK";
  }, { fragmentResponses: false });
  return { requests, url: `127.0.0.1:${(server.address() as AddressInfo).port}` };
}

test("a client with a password asks for events after it signed in", async () => {
  const { requests, url } = await signInServer(["TOPOLOGY_CHANGED"]);

  const adapter = await NativeAdapter.fromUrl(`ferric://app:pw@${url}`, { events: ["TOPOLOGY_CHANGED"] });
  await adapter.close();

  expect(requests.map((request) => request.opcode))
    .toEqual([OPCODES.startup, OPCODES.auth, OPCODES.subscribeEvents]);
  expect(field(requests[0]?.payload, "events")).toBeUndefined();
  expect(String(field(requests[2]?.payload, "events"))).toBe("TOPOLOGY_CHANGED");
});

test("a server that has no events is not asked for any", async () => {
  const { requests, url } = await signInServer(undefined);

  const adapter = await NativeAdapter.fromUrl(`ferric://app:pw@${url}`, { events: ["TOPOLOGY_CHANGED"] });
  await adapter.close();

  expect(requests.map((request) => request.opcode)).toEqual([OPCODES.startup, OPCODES.auth]);
});

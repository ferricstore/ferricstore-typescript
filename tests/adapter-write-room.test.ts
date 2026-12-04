import { Buffer } from "node:buffer";
import { expect, test } from "vitest";

import { BackpressureSocket, directNativeAdapter, waitFor } from "./adapter-test-support.js";

/** A socket that never takes another write before it drains. */
class StalledSocket extends BackpressureSocket {
  override write(frame: Buffer): boolean {
    this.writes.push(frame);
    return false;
  }
}

function queuedBytes(adapter: object): number {
  return (adapter as { writeQueue: { queuedWriteBytes: number } }).writeQueue.queuedWriteBytes;
}

/** Whether each request has settled yet. */
function tracked(requests: Promise<unknown>[]): boolean[] {
  const settled = requests.map(() => false);
  requests.forEach((request, index) => {
    request.then(() => (settled[index] = true), () => (settled[index] = true));
  });
  return settled;
}

const pause = async (ms: number): Promise<void> => await new Promise((settle) => setTimeout(settle, ms));

test("a request waits for room behind socket backpressure, then goes out in order", async () => {
  const socket = new BackpressureSocket();
  const adapter = directNativeAdapter(socket, 64, 1_000);
  const requests = ["key-one", "key-two", "key-three"].map((key) =>
    adapter.executeCommand("SET", key, Buffer.alloc(100))
  );
  const settled = tracked(requests);

  try {
    await pause(20);
    expect(settled).toEqual([false, false, false]);
    expect(socket.writes).toHaveLength(1);

    socket.emit("drain");
    await waitFor(() => socket.writes.length === 3);
    expect(socket.writes.map((frame) => ["key-one", "key-two", "key-three"].find((key) => frame.includes(key))))
      .toEqual(["key-one", "key-two", "key-three"]);
  } finally {
    await adapter.close();
    await Promise.allSettled(requests);
  }
});

test("a request still waiting for room when its time is up fails as unsent", async () => {
  const socket = new BackpressureSocket();
  const adapter = directNativeAdapter(socket, 64, 40);
  const requests = ["key-one", "key-two", "key-three"].map((key) =>
    adapter.executeCommand("SET", key, Buffer.alloc(100))
  );
  void Promise.allSettled(requests);

  try {
    await expect(requests[2]).rejects.toMatchObject({ code: "request_timeout", requestDisposition: "unsent" });
    expect(socket.writes).toHaveLength(1);
  } finally {
    await adapter.close();
    await Promise.allSettled(requests);
  }
});

test("waiting requests go one at a time: the queue holds at most one frame past its limit", async () => {
  const socket = new StalledSocket();
  const limit = 64;
  const adapter = directNativeAdapter(socket, limit, 5_000);
  const keys = Array.from({ length: 6 }, (_, index) => `key-${index}`);
  const requests = keys.map((key) => adapter.executeCommand("SET", key, Buffer.alloc(100)));
  void Promise.allSettled(requests);

  try {
    await waitFor(() => socket.writes.length === 1);
    const frameBytes = socket.writes[0]?.byteLength ?? 0;
    for (let written = 2; written <= keys.length; written += 1) {
      expect(queuedBytes(adapter)).toBeLessThanOrEqual(limit + frameBytes);
      socket.emit("drain");
      await waitFor(() => socket.writes.length === written);
      await pause(5);
      expect(socket.writes).toHaveLength(written);
    }
    expect(socket.writes.map((frame) => keys.find((key) => frame.includes(key)))).toEqual(keys);
  } finally {
    await adapter.close();
    await Promise.allSettled(requests);
  }
});

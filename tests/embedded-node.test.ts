import { chmod, mkdtemp, readFile, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";

import { embeddedClient } from "../src/client-embedded.js";
import { EmbeddedNode, embeddedBinaryPath } from "../src/index.js";

const started: EmbeddedNode[] = [];

afterEach(async () => {
  await Promise.all(started.splice(0).map(async (node) => await node.stop()));
});

/** A stand-in node: a script that records its arguments and behaves as `body` says. */
async function fakeNode(body: string): Promise<{ binary: string; dir: string }> {
  const dir = await mkdtemp(join(tmpdir(), "ferricstore-embedded-"));
  const binary = join(dir, "fake-node.mjs");
  await writeFile(
    binary,
    `#!/usr/bin/env node\nimport { writeFileSync } from "node:fs";\nconst dir = ${JSON.stringify(dir)};\nwriteFileSync(${JSON.stringify(join(dir, "args.json"))}, JSON.stringify(process.argv.slice(2)));\nwriteFileSync(${JSON.stringify(join(dir, "env.json"))}, JSON.stringify({ stopWithStdin: process.env.FERRICSTORE_STOP_WITH_STDIN ?? null }));\n${body}\n`
  );
  await chmod(binary, 0o755);
  return { binary, dir };
}

/** Stops on SIGTERM, as every node does. */
const ON_SIGTERM = `process.on("SIGTERM", () => { writeFileSync(dir + "/stopped-by", "SIGTERM"); process.exit(0); });
process.stdout.write("starting\\nREADY port=45678 shards=16\\n");
setInterval(() => {}, 1_000);`;

/** Also stops once its standard input closes when told to, as ferricstore2 0.1.1 does. */
const READY_AND_WAIT = `${ON_SIGTERM}
if (process.env.FERRICSTORE_STOP_WITH_STDIN === "true") {
  process.stdin.on("end", () => { writeFileSync(dir + "/stopped-by", "stdin"); process.exit(0); });
  process.stdin.resume();
}`;

describe("EmbeddedNode", () => {
  it("starts the node on a free local port and reads the port it listens on", async () => {
    const { binary, dir } = await fakeNode(READY_AND_WAIT);
    const node = await EmbeddedNode.start({ binaryPath: binary, dataDir: join(dir, "data") });
    started.push(node);

    expect(node.port).toBe(45678);
    expect(node.url).toBe("ferric://127.0.0.1:45678");
    const args = JSON.parse(await readFile(join(dir, "args.json"), "utf8")) as string[];
    expect(args).toEqual([
      "--data-dir", join(dir, "data"), "--host", "127.0.0.1", "--port", "0", "--client-clock", "false",
      "--max-node-inbound-bytes", String(64 * 1024 * 1024)
    ]);
    const env = JSON.parse(await readFile(join(dir, "env.json"), "utf8")) as { stopWithStdin: string | null };
    expect(env.stopWithStdin).toBe("true");
  });

  it("passes the caller's flags and its clock choice", async () => {
    const { binary, dir } = await fakeNode(READY_AND_WAIT);
    const node = await EmbeddedNode.start({
      binaryPath: binary,
      clientClock: true,
      dataDir: join(dir, "data"),
      nodeArgs: ["--shards", "4"]
    });
    started.push(node);

    const args = JSON.parse(await readFile(join(dir, "args.json"), "utf8")) as string[];
    expect(args.slice(-6)).toEqual([
      "--client-clock", "true", "--max-node-inbound-bytes", String(64 * 1024 * 1024), "--shards", "4"
    ]);
  });

  it("passes the caller's limit on request bytes in flight", async () => {
    const { binary, dir } = await fakeNode(READY_AND_WAIT);
    const node = await EmbeddedNode.start({ binaryPath: binary, dataDir: join(dir, "data"), maxInFlightBytes: 1_048_576 });
    started.push(node);

    const args = JSON.parse(await readFile(join(dir, "args.json"), "utf8")) as string[];
    expect(args.slice(-2)).toEqual(["--max-node-inbound-bytes", "1048576"]);
  });

  it("refuses a limit on request bytes in flight the node cannot take", async () => {
    for (const maxInFlightBytes of [0, 1.5, 2 ** 32]) {
      await expect(EmbeddedNode.start({ binaryPath: "/nowhere", dataDir: "/nowhere", maxInFlightBytes })).rejects.toThrow(
        /maxInFlightBytes must be an integer from 1 to 4294967295/
      );
    }
  });

  it("stops the node by closing its input, and reports its exit", async () => {
    const { binary, dir } = await fakeNode(READY_AND_WAIT);
    const node = await EmbeddedNode.start({ binaryPath: binary, dataDir: join(dir, "data") });

    await node.stop();

    await expect(node.exited).resolves.toBe(0);
    expect(await readFile(join(dir, "stopped-by"), "utf8")).toBe("stdin");
    await node.stop();
  });

  it("stops a node that does not stop with its input by SIGTERM", async () => {
    const { binary, dir } = await fakeNode(ON_SIGTERM);
    const node = await EmbeddedNode.start({ binaryPath: binary, dataDir: join(dir, "data") });

    await node.stop();

    await expect(node.exited).resolves.toBe(0);
    expect(await readFile(join(dir, "stopped-by"), "utf8")).toBe("SIGTERM");
  });

  it("fails with the node's own output when it exits before listening", async () => {
    const { binary, dir } = await fakeNode(`process.stderr.write("data directory is not writable\\n"); process.exit(3);`);

    await expect(EmbeddedNode.start({ binaryPath: binary, dataDir: join(dir, "data") })).rejects.toThrow(
      /exited with code 3 before it was ready[\s\S]*data directory is not writable/
    );
  });

  it("fails after the start timeout, naming a node that may hold the data directory", async () => {
    const { binary, dir } = await fakeNode(`setInterval(() => {}, 1_000);`);

    await expect(
      EmbeddedNode.start({ binaryPath: binary, dataDir: join(dir, "data"), startTimeoutMs: 300 })
    ).rejects.toThrow(/not ready within 300 ms[\s\S]*another node may hold/);
  });

  it("embedded() gives the node its own options and the client the rest", async () => {
    const { binary, dir } = await fakeNode(READY_AND_WAIT);
    let clientOptions: object = {};

    await expect(
      embeddedClient({ binaryPath: binary, dataDir: join(dir, "data"), maxInFlightBytes: 2048 }, (_url, options) => {
        clientOptions = options;
        return Promise.reject(new Error("connect refused"));
      })
    ).rejects.toThrow("connect refused");

    expect(Object.keys(clientOptions)).toEqual([]);
    const args = JSON.parse(await readFile(join(dir, "args.json"), "utf8")) as string[];
    expect(args.slice(-2)).toEqual(["--max-node-inbound-bytes", "2048"]);
  });

  it("names the package to install when no binary is found", () => {
    expect(() => embeddedBinaryPath(undefined, {})).toThrow(/npm install @ferricstore\/ferricstore2/);
  });

  it("prefers an explicit binary, then FERRICSTORE_BINARY", () => {
    expect(embeddedBinaryPath("/opt/ferricstore2", { FERRICSTORE_BINARY: "/usr/bin/other" })).toBe("/opt/ferricstore2");
    expect(embeddedBinaryPath(undefined, { FERRICSTORE_BINARY: "/usr/bin/other" })).toBe("/usr/bin/other");
  });
});

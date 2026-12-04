import { chmod, mkdtemp, readFile, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";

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
    `#!/usr/bin/env node\nimport { writeFileSync } from "node:fs";\nwriteFileSync(${JSON.stringify(join(dir, "args.json"))}, JSON.stringify(process.argv.slice(2)));\n${body}\n`
  );
  await chmod(binary, 0o755);
  return { binary, dir };
}

const READY_AND_WAIT = `process.on("SIGTERM", () => { process.stdout.write("stopping\\n"); process.exit(0); });
process.stdout.write("starting\\nREADY port=45678 shards=16\\n");
setInterval(() => {}, 1_000);`;

describe("EmbeddedNode", () => {
  it("starts the node on a free local port and reads the port it listens on", async () => {
    const { binary, dir } = await fakeNode(READY_AND_WAIT);
    const node = await EmbeddedNode.start({ binaryPath: binary, dataDir: join(dir, "data") });
    started.push(node);

    expect(node.port).toBe(45678);
    expect(node.url).toBe("ferric://127.0.0.1:45678");
    const args = JSON.parse(await readFile(join(dir, "args.json"), "utf8")) as string[];
    expect(args).toEqual([
      "--data-dir", join(dir, "data"), "--host", "127.0.0.1", "--port", "0", "--client-clock", "true"
    ]);
  });

  it("passes the caller's flags and its clock choice", async () => {
    const { binary, dir } = await fakeNode(READY_AND_WAIT);
    const node = await EmbeddedNode.start({
      binaryPath: binary,
      clientClock: false,
      dataDir: join(dir, "data"),
      nodeArgs: ["--shards", "4"]
    });
    started.push(node);

    const args = JSON.parse(await readFile(join(dir, "args.json"), "utf8")) as string[];
    expect(args.slice(-4)).toEqual(["--client-clock", "false", "--shards", "4"]);
  });

  it("stops the node and reports its exit", async () => {
    const { binary, dir } = await fakeNode(READY_AND_WAIT);
    const node = await EmbeddedNode.start({ binaryPath: binary, dataDir: join(dir, "data") });

    await node.stop();

    await expect(node.exited).resolves.toBe(0);
    await node.stop();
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

  it("names the package to install when no binary is found", () => {
    expect(() => embeddedBinaryPath(undefined, {})).toThrow(/npm install @ferricstore\/ferricstore2/);
  });

  it("prefers an explicit binary, then FERRICSTORE_BINARY", () => {
    expect(embeddedBinaryPath("/opt/ferricstore2", { FERRICSTORE_BINARY: "/usr/bin/other" })).toBe("/opt/ferricstore2");
    expect(embeddedBinaryPath(undefined, { FERRICSTORE_BINARY: "/usr/bin/other" })).toBe("/usr/bin/other");
  });
});

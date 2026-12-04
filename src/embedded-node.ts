import { spawn, type ChildProcess } from "node:child_process";
import { mkdir } from "node:fs/promises";
import { createRequire } from "node:module";
import { dirname, join, resolve } from "node:path";
import process from "node:process";

/** Options for {@link EmbeddedNode.start}. */
export interface EmbeddedNodeOptions {
  /** The directory the node keeps its data in; created when missing. One node at a time holds it. */
  readonly dataDir: string;
  /**
   * The `ferricstore2` binary. Default: `FERRICSTORE_BINARY`, then the
   * `@ferricstore/ferricstore2-<platform>-<arch>` package that
   * `npm install @ferricstore/ferricstore2` brings.
   */
  readonly binaryPath?: string;
  /** More node flags, for example `["--shards", "4"]`. */
  readonly nodeArgs?: readonly string[];
  /** Whether the node takes commands' `nowMs` from this process's clock. Default `true`. */
  readonly clientClock?: boolean;
  /** How long to wait for the node to listen. Default 30 s. */
  readonly startTimeoutMs?: number;
  /** How long {@link EmbeddedNode.stop} waits before killing the node. Default 10 s. */
  readonly stopTimeoutMs?: number;
}

const OUTPUT_TAIL_BYTES = 16 * 1024;
const READY = /^READY port=(\d+)/mu;
const running = new Set<ChildProcess>();
let exitHookInstalled = false;

/**
 * A `ferricstore2` node this process runs as a child, on a free port of
 * 127.0.0.1, for a client to connect to. Its data lives in `dataDir` and
 * survives restarts. The node stops with {@link stop}, and with this process.
 */
export class EmbeddedNode {
  /** The URL a client connects to. */
  readonly url: string;
  /** Resolves with the node's exit code once it has exited. */
  readonly exited: Promise<number | null>;

  private constructor(
    private readonly child: ChildProcess,
    readonly port: number,
    exited: Promise<number | null>,
    private readonly stopTimeoutMs: number
  ) {
    this.url = `ferric://127.0.0.1:${port}`;
    this.exited = exited;
  }

  /** The node's process id. */
  get pid(): number | undefined {
    return this.child.pid;
  }

  /** Starts a node in `dataDir` and resolves once it listens. */
  static async start(options: EmbeddedNodeOptions): Promise<EmbeddedNode> {
    const binary = embeddedBinaryPath(options.binaryPath);
    const dataDir = resolve(options.dataDir);
    await mkdir(dataDir, { recursive: true });
    const args = [
      "--data-dir", dataDir, "--host", "127.0.0.1", "--port", "0",
      "--client-clock", options.clientClock === false ? "false" : "true",
      ...(options.nodeArgs ?? [])
    ];
    const child = spawn(binary, args, { stdio: ["ignore", "pipe", "pipe"], windowsHide: true });
    track(child);
    const output = { text: "" };
    const remember = (chunk: Buffer): void => {
      output.text = (output.text + chunk.toString("utf8")).slice(-OUTPUT_TAIL_BYTES);
    };
    child.stdout?.on("data", remember);
    child.stderr?.on("data", remember);
    const exited = new Promise<number | null>((settle) => {
      // "close" follows the last of the node's output, which a failure reports.
      child.once("close", (code) => {
        running.delete(child);
        settle(code);
      });
      child.once("error", () => {
        running.delete(child);
        settle(null);
      });
    });
    const port = await ready(child, output, exited, options.startTimeoutMs ?? 30_000, binary);
    return new EmbeddedNode(child, port, exited, options.stopTimeoutMs ?? 10_000);
  }

  /** Stops the node: SIGTERM, then SIGKILL after the stop timeout. Safe to call twice. */
  async stop(): Promise<void> {
    if (this.child.exitCode != null || this.child.signalCode != null) {
      await this.exited;
      return;
    }
    this.child.kill("SIGTERM");
    let timer: NodeJS.Timeout | undefined;
    const late = new Promise<"late">((settle) => {
      timer = setTimeout(() => settle("late"), this.stopTimeoutMs);
    });
    try {
      if ((await Promise.race([this.exited, late])) === "late") {
        this.child.kill("SIGKILL");
        await this.exited;
      }
    } finally {
      clearTimeout(timer);
    }
  }
}

/** The `ferricstore2` binary to start: `explicit`, `FERRICSTORE_BINARY`, then the platform package. */
export function embeddedBinaryPath(
  explicit?: string,
  env: Readonly<Record<string, string | undefined>> = process.env
): string {
  if (explicit != null && explicit !== "") return explicit;
  const fromEnv = env.FERRICSTORE_BINARY;
  if (fromEnv != null && fromEnv !== "") return fromEnv;
  const platformPackage = `@ferricstore/ferricstore2-${process.platform}-${process.arch}`;
  for (const base of [process.cwd(), dirname(process.argv[1] ?? process.cwd())]) {
    try {
      const manifest = createRequire(join(base, "index.js")).resolve(`${platformPackage}/package.json`);
      return join(dirname(manifest), "bin", "ferricstore2");
    } catch {
      // Not installed where this base resolves; try the next.
    }
  }
  throw new Error(
    `no ferricstore2 binary for ${process.platform}-${process.arch}: run \`npm install @ferricstore/ferricstore2\`, ` +
      "set FERRICSTORE_BINARY, or pass binaryPath"
  );
}

async function ready(
  child: ChildProcess,
  output: { readonly text: string },
  exited: Promise<number | null>,
  timeoutMs: number,
  binary: string
): Promise<number> {
  let timer: NodeJS.Timeout | undefined;
  let onData: (() => void) | undefined;
  const failure = (message: string): Error => new Error(`${message}\n${output.text.trim()}`.trim());
  try {
    return await new Promise<number>((settle, fail) => {
      onData = () => {
        const match = READY.exec(output.text);
        if (match?.[1] != null) settle(Number(match[1]));
      };
      child.stdout?.on("data", onData);
      onData();
      child.once("error", (error) => fail(failure(`could not start ${binary}: ${error.message}`)));
      void exited.then((code) => fail(failure(`the ferricstore2 node exited with code ${String(code)} before it was ready`)));
      timer = setTimeout(() => {
        child.kill("SIGKILL");
        fail(failure(
          `the ferricstore2 node was not ready within ${timeoutMs} ms; another node may hold its data directory`
        ));
      }, timeoutMs);
    });
  } finally {
    clearTimeout(timer);
    if (onData != null) child.stdout?.off("data", onData);
  }
}

/** Kills every running node when this process exits, so none outlives it. */
function track(child: ChildProcess): void {
  running.add(child);
  if (exitHookInstalled) return;
  exitHookInstalled = true;
  process.once("exit", () => {
    for (const node of running) node.kill("SIGKILL");
  });
}

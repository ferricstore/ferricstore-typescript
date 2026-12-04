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
  /**
   * Whether the node takes the `nowMs` commands carry. Default `false`: the
   * node's own clock decides due times and leases, as a server's does. This
   * process and the node share the machine's clock either way.
   */
  readonly clientClock?: boolean;
  /**
   * The most request bytes the node holds at once. A request keeps its bytes
   * counted until its reply, after its change is durable; past the limit, the
   * next requests wait in this process. Default 64 MiB (a server's is 256 MiB),
   * so a burst of big payloads is not held twice: once by your application,
   * once by the node. It is not a limit on one payload: a request larger than
   * it waits until the node holds nothing else, then goes alone. Sets the
   * node's `--max-node-inbound-bytes`.
   */
  readonly maxInFlightBytes?: number;
  /** How long to wait for the node to listen. Default 30 s. */
  readonly startTimeoutMs?: number;
  /** How long {@link EmbeddedNode.stop} waits before killing the node. Default 10 s. */
  readonly stopTimeoutMs?: number;
}

const OUTPUT_TAIL_BYTES = 16 * 1024;
/** How long {@link EmbeddedNode.stop} waits for the node to stop on its own once its input closes. */
const STDIN_STOP_MS = 2_000;
const DEFAULT_IN_FLIGHT_BYTES = 64 * 1024 * 1024;
const MAX_IN_FLIGHT_BYTES = 0xffff_ffff;
const READY = /^READY port=(\d+)/mu;
const running = new Set<ChildProcess>();
let exitHookInstalled = false;

/**
 * A `ferricstore2` node this process runs as a child, on a free port of
 * 127.0.0.1, for a client to connect to. Its data lives in `dataDir` and
 * survives restarts. The node stops with {@link stop}, and with this process
 * however it ends: the node stops once its standard input, a pipe from this
 * process, closes, which the operating system does on a crash or `kill -9`
 * too, so it never keeps holding `dataDir` (ferricstore2 0.1.1 or newer).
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
    const inFlightBytes = options.maxInFlightBytes ?? DEFAULT_IN_FLIGHT_BYTES;
    if (!Number.isInteger(inFlightBytes) || inFlightBytes < 1 || inFlightBytes > MAX_IN_FLIGHT_BYTES) {
      throw new RangeError(`maxInFlightBytes must be an integer from 1 to ${MAX_IN_FLIGHT_BYTES}, not ${inFlightBytes}`);
    }
    const binary = embeddedBinaryPath(options.binaryPath);
    const dataDir = resolve(options.dataDir);
    await mkdir(dataDir, { recursive: true });
    const args = [
      "--data-dir", dataDir, "--host", "127.0.0.1", "--port", "0",
      "--client-clock", options.clientClock === true ? "true" : "false",
      // Before the caller's flags: the node takes a flag's last value.
      "--max-node-inbound-bytes", String(inFlightBytes),
      ...(options.nodeArgs ?? [])
    ];
    // Standard input stays open while this process lives: the node stops once
    // it closes. An older node ignores the setting.
    const child = spawn(binary, args, {
      env: { ...process.env, FERRICSTORE_STOP_WITH_STDIN: "true" },
      stdio: ["pipe", "pipe", "pipe"],
      windowsHide: true
    });
    child.stdin?.on("error", () => {
      // The node exited first; its exit is reported through `exited`.
    });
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

  /**
   * Stops the node: closes its input, which a node stops on cleanly; then
   * SIGTERM, and SIGKILL after the stop timeout. Safe to call twice.
   */
  async stop(): Promise<void> {
    if (this.child.exitCode != null || this.child.signalCode != null) {
      await this.exited;
      return;
    }
    this.child.stdin?.end();
    if (await settledWithin(this.exited, STDIN_STOP_MS)) return;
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

/** Whether `promise` settles within `ms`. */
async function settledWithin(promise: Promise<unknown>, ms: number): Promise<boolean> {
  let timer: NodeJS.Timeout | undefined;
  const late = new Promise<false>((settle) => {
    timer = setTimeout(() => settle(false), ms);
  });
  try {
    return await Promise.race([promise.then(() => true), late]);
  } finally {
    clearTimeout(timer);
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

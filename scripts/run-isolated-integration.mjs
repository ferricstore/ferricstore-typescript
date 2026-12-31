import { execFileSync, spawn } from "node:child_process";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { clearTimeout, setTimeout } from "node:timers";
import { fileURLToPath } from "node:url";

const scriptDir = dirname(fileURLToPath(import.meta.url));
const npm = process.platform === "win32" ? "npm.cmd" : "npm";
const READY = /^READY port=(\d+)/mu;
const OUTPUT_TAIL_BYTES = 32 * 1024;

const binary = execFileSync(join(scriptDir, "ensure-ferricstore2.sh"), {
  encoding: "utf8",
  env: process.env
}).trim();

const groups = [
  ["core SDK", "tests/integration/live.test.ts"],
  ["documented examples", "tests/integration/live-examples.test.ts"],
  ["large payloads", "tests/integration/live-big-payloads.test.ts"],
  ["claim preference", "tests/integration/live-claim-preference.test.ts"],
  ["compact Flow wire codecs", "tests/integration/live-compact-codecs.test.ts"],
  ["crashed worker state", "tests/integration/live-crashed-state.test.ts"],
  ["durable step", "tests/integration/live-durable-step.test.ts"],
  ["embedded node", "tests/integration/live-embedded.test.ts"],
  ["Flow release", "tests/integration/live-flow-release.test.ts"],
  ["Flow push delivery", "tests/integration/live-push-delivery.test.ts"],
  ["Flow retention cleanup", "tests/integration/live-retention.test.ts"],
  ["Flow query planner", "tests/integration/live-query.test.ts"],
  ["temporary logins", "tests/integration/live-temporary-logins.test.ts"],
  ["v0.2.18 features", "tests/integration/live-v0-2-18.test.ts"],
  [
    "Flow repair and indexes",
    "tests/integration/live-store-flow.test.ts",
    "covers Flow state-machine repair and index commands"
  ],
  ["rewind reason persistence", "tests/integration/live-rewind-reason.test.ts"],
  [
    "Flow governance",
    "tests/integration/live-governance-workflow.test.ts",
    "covers fused Flow, schedule, query, and governance helpers"
  ],
  [
    "queue and workflow",
    "tests/integration/live-governance-workflow.test.ts",
    "covers queue and workflow wrappers against the live server"
  ],
  [
    "automatic batching",
    "tests/integration/live-governance-workflow.test.ts",
    "auto-batches concurrent safe API calls over the native protocol"
  ]
];

for (const [name, file, testName] of groups) {
  process.stdout.write(`\nRunning ${name} integration against a fresh ferricstore2 node\n`);
  const server = await startFerricstore2(binary);
  try {
    await run(
      process.execPath,
      [join(scriptDir, "wait-for-ferricstore.mjs")],
      {
        ...process.env,
        FERRICSTORE_HOST: "127.0.0.1",
        FERRICSTORE_PORT: String(server.port)
      }
    );
    await run(
      npm,
      [
        "exec",
        "--",
        "vitest",
        "run",
        file,
        ...(testName == null ? [] : ["-t", testName])
      ],
      {
        ...process.env,
        FERRICSTORE_BINARY: binary,
        FERRICSTORE_INTEGRATION: "1",
        FERRICSTORE_URL: `ferric://127.0.0.1:${server.port}`
      }
    );
  } catch (error) {
    if (server.output.text.trim().length > 0) {
      process.stderr.write(`\nferricstore2 output:\n${server.output.text.trim()}\n`);
    }
    throw error;
  } finally {
    await server.stop();
  }
}

async function startFerricstore2(binaryPath) {
  const workDir = await mkdtemp(join(tmpdir(), "ferricstore-ts-isolated-"));
  const dataDir = join(workDir, "data");
  const child = spawn(
    binaryPath,
    [
      "--data-dir",
      dataDir,
      "--host",
      "127.0.0.1",
      "--port",
      "0",
      "--client-clock",
      "true"
    ],
    {
      env: { ...process.env, FERRICSTORE_STOP_WITH_STDIN: "true" },
      stdio: ["pipe", "pipe", "pipe"]
    }
  );
  child.stdin?.on("error", () => undefined);
  const output = { text: "" };
  const remember = (chunk) => {
    output.text = (output.text + chunk.toString("utf8")).slice(-OUTPUT_TAIL_BYTES);
  };
  child.stdout?.on("data", remember);
  child.stderr?.on("data", remember);

  const exited = new Promise((resolve) => {
    child.once("close", (code) => resolve(code));
    child.once("error", () => resolve(null));
  });

  const stop = async () => {
    try {
      if (child.exitCode == null && child.signalCode == null) {
        child.stdin?.end();
        const stopped = await Promise.race([
          exited.then(() => true),
          new Promise((resolve) => setTimeout(() => resolve(false), 2_000))
        ]);
        if (!stopped) {
          child.kill("SIGTERM");
          const terminated = await Promise.race([
            exited.then(() => true),
            new Promise((resolve) => setTimeout(() => resolve(false), 5_000))
          ]);
          if (!terminated) {
            child.kill("SIGKILL");
            await exited;
          }
        }
      } else {
        await exited;
      }
    } finally {
      await rm(workDir, { force: true, recursive: true });
    }
  };

  try {
    const port = await waitForReadyPort(child, output, exited, 30_000);
    return { output, port, stop };
  } catch (error) {
    await stop();
    throw error;
  }
}

function waitForReadyPort(child, output, exited, timeoutMs) {
  return new Promise((resolve, reject) => {
    let timer;
    const finish = (fn, value) => {
      clearTimeout(timer);
      child.stdout?.off("data", onData);
      fn(value);
    };
    const onData = () => {
      const match = READY.exec(output.text);
      if (match?.[1] != null) finish(resolve, Number(match[1]));
    };
    child.stdout?.on("data", onData);
    onData();
    child.once("error", (error) => {
      finish(reject, new Error(`failed to start ferricstore2: ${error.message}\n${output.text}`));
    });
    void exited.then((code) => {
      finish(reject, new Error(`ferricstore2 exited with code ${String(code)} before READY\n${output.text}`));
    });
    timer = setTimeout(() => {
      finish(reject, new Error(`ferricstore2 did not print READY within ${timeoutMs} ms\n${output.text}`));
    }, timeoutMs);
  });
}

function run(command, args, env = process.env) {
  return new Promise((resolve, reject) => {
    const child = spawn(command, args, { env, stdio: "inherit" });
    child.once("error", reject);
    child.once("exit", (code, signal) => {
      if (code === 0) {
        resolve();
        return;
      }
      reject(new Error(
        `${command} ${args.join(" ")} failed${signal == null ? ` with exit code ${code}` : ` from ${signal}`}`
      ));
    });
  });
}

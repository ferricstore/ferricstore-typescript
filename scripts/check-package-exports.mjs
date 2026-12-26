import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { builtinModules, createRequire } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";

const require = createRequire(import.meta.url);

const esm = await import("@ferricstore/ferricstore");
const cjs = require("@ferricstore/ferricstore");
const langgraphEsm = await import("@ferricstore/ferricstore/langgraph");
const langgraphCjs = require("@ferricstore/ferricstore/langgraph");
const agentsEsm = await import("@ferricstore/ferricstore/openai-agents");
const agentsCjs = require("@ferricstore/ferricstore/openai-agents");

for (const exportName of ["FerricStoreClient", "JsonCodec", "QueueClient", "WorkflowClient"]) {
  assert.equal(typeof esm[exportName], "function", `ESM export ${exportName} must be available`);
  assert.equal(typeof cjs[exportName], "function", `CJS export ${exportName} must be available`);
}

assert.ok(new esm.JsonCodec());
assert.ok(new cjs.JsonCodec());

for (const exportName of ["FerricStoreSaver", "FerricStoreStore", "LangGraphFlow"]) {
  assert.equal(typeof langgraphEsm[exportName], "function", `LangGraph ESM export ${exportName} must be available`);
  assert.equal(typeof langgraphCjs[exportName], "function", `LangGraph CJS export ${exportName} must be available`);
}

assert.equal(typeof agentsEsm.FerricStoreSession, "function", "OpenAI Agents ESM Session export must be available");
assert.equal(typeof agentsCjs.FerricStoreSession, "function", "OpenAI Agents CJS Session export must be available");

// The command has to run where only this package is installed.
const { bin } = require("@ferricstore/ferricstore/package.json");
const command = join(import.meta.dirname, "..", bin["ferricstore-check"]);
const imported = [...readFileSync(command, "utf8").matchAll(/^\s*(?:import|export)\b[^;]*?\bfrom\s*"([^"]+)"/gmu)]
  .map(([, module]) => module.replace(/^node:/u, ""));
assert.ok(imported.length > 0 && imported.every((module) => builtinModules.includes(module)), `imports of the command: ${imported}`);
const folder = mkdtempSync(join(tmpdir(), "ferricstore-check-"));
try {
  writeFileSync(join(folder, "app.ts"), `
    import { WorkflowClient, transition, type FerricStoreClient } from "@ferricstore/ferricstore";
    declare const client: FerricStoreClient;
    new WorkflowClient(client).workflow({ type: "order" }).state("queued", async () => transition("lost"));
  `);
  const { status, stdout, stderr } = spawnSync(process.execPath, [command, "."], { cwd: folder, encoding: "utf8" });
  assert.deepEqual([status, stderr], [1, ""], "ferricstore-check must find the mistake");
  assert.match(stdout, /app\.ts:4: error FLOW001: "queued" goes to "lost"/u);
} finally {
  rmSync(folder, { recursive: true });
}

console.log("package exports smoke passed");

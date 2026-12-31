import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";

import { collectExamples } from "../documentation/examples.js";
import { runExample, runProgram } from "../documentation/live-examples.js";

const repositoryRoot = fileURLToPath(new URL("../..", import.meta.url));

// Runs a real ferricstore2 binary: set FERRICSTORE_BINARY to one.
const binary = process.env.FERRICSTORE_BINARY;
// Files whose examples are about Flows, which is all that ferricstore2 has. The pages left out are
// about the key-value stores, agent memory, and clusters and certificates.
const flowFiles = new RegExp([
  "src/(client|claim-preference|outcomes|temporary-logins|types|queue|queue-worker|worker-(types|drain|lease-guard)|workflow[a-z-]*)",
  "src/client-(claims|producer|releases|mutations|flow-support|management|schedules|flow-query|options|admin-options|temporary-logins)",
  "src/flow-(fork|policy|child-results|query-types|query-projection)",
  "README|docs/(?!key-value|agent-frameworks|connections|archive)[a-z-]+"
].map((name) => `^(${name})[.](ts|md)$`).join("|"), "u");
// Legacy APIs retained for semver compatibility that ferricstore2 does not implement.
const legacyOnly = /invocation|ensureNamespace|rateLimitAdd|keyInfo|fetchOrCompute/u;
const legacyPage = "docs/key-value.md";

const examples = collectExamples(repositoryRoot);
const programs = examples.filter((example) => example.runnable);

describe.skipIf(binary == null || binary === "")("documentation on an embedded node", () => {
  it.concurrent.each(examples.filter((example) => !example.runnable && flowFiles.test(example.file) && !legacyOnly.test(example.code)))(
    "runs the example at $file:$line",
    async (example) => { await runExample(example); },
    30_000
  );

  it.concurrent.each(programs.filter((program) => program.file !== legacyPage))(
    "runs the program at $file:$line",
    async (program) => {
      const printed = await runProgram(program);
      if (program.output != null) expect(printed).toBe(program.output);
    },
    30_000
  );
});

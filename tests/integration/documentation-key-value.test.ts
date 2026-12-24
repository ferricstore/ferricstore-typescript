import { fileURLToPath } from "node:url";
import { expect, it } from "vitest";

import { collectExamples } from "../documentation/examples.js";
import { runProgramWith } from "../documentation/live-examples.js";
import { integrationClient } from "./live-support.js";

const repositoryRoot = fileURLToPath(new URL("../..", import.meta.url));
const programs = collectExamples(repositoryRoot)
  .filter((example) => example.runnable && example.file === "docs/key-value.md");

it.each(programs)("runs the program at $file:$line", async (program) => {
  expect(await runProgramWith(program, integrationClient)).toBe(program.output);
}, 30_000);

import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";

const repositoryRoot = fileURLToPath(new URL("..", import.meta.url));

describe("public durable workflow documentation", () => {
  it("covers replay, external idempotency, waiting handoff, and migration", () => {
    const workflows = page("docs/workflows.md");

    expect(page("README.md")).toContain("TypeScript SDK `0.24.0` requires FerricStore server");
    for (const required of [
      "The step name must remain stable across retries",
      "external systems still need the same stable provider idempotency key",
      "A waiting workflow does not occupy a worker",
      "any available worker can acquire a fresh lease",
      "`stepContinue()` remains available only as a deprecated low-level migration API"
    ]) {
      expect(workflows).toContain(required);
    }
  });
});

/** The text of a page on one line, without the marks for bold text. */
function page(path: string): string {
  return readFileSync(`${repositoryRoot}/${path}`, "utf8").replace(/\*\*/gu, "").replace(/\s+/gu, " ");
}

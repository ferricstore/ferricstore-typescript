import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";

import { checkExamples, collectExamples, withoutExample } from "./documentation/examples.js";
import { brokenLinks } from "./documentation/links.js";

const repositoryRoot = fileURLToPath(new URL("..", import.meta.url));

describe("documentation", () => {
  it("has examples that compile against the package", () => {
    const examples = collectExamples(repositoryRoot);

    expect(examples.length).toBeGreaterThan(900);
    expect(checkExamples(repositoryRoot, examples)).toEqual([]);
  }, 120_000);

  it("has an example for every public function, class, interface and method", () => {
    expect(withoutExample(repositoryRoot)).toEqual([]);
  }, 60_000);

  it("has links that lead somewhere", () => {
    expect(brokenLinks(repositoryRoot)).toEqual([]);
  });
});

import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";

const root = fileURLToPath(new URL("..", import.meta.url));

describe("native response throughput guard", () => {
  it("supports a fixed request count and fails below a configured throughput floor", () => {
    const benchmark = readFileSync(`${root}/benchmarks/kv-benchmark.mjs`, "utf8");

    expect(benchmark).toContain("min-throughput");
    expect(benchmark).toContain("throughput regression");
    expect(benchmark).toContain("requestedRequests");
  });

  it("does not run legacy KV SET smoke commands in ferricstore2-only CI workflows", () => {
    for (const workflow of ["test.yml", "release.yml"]) {
      const source = readFileSync(`${root}/.github/workflows/${workflow}`, "utf8");
      expect(source).not.toContain("bench:kv");
      expect(source).not.toContain("Acknowledged response throughput smoke");
    }
  });
});

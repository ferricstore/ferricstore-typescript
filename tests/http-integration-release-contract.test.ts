import { readFileSync } from "node:fs";
import { describe, expect, it } from "vitest";

function repositoryFile(path: string): string {
  return readFileSync(new URL(`../${path}`, import.meta.url), "utf8");
}

function expectImmutableFerricStoreImages(contents: string): void {
  for (const line of contents.split("\n")) {
    if (line.includes("quay.io/ferricstore/ferricstore:")) expect(line).toContain("@sha256:");
  }
}

describe("TLS HTTP release gate", () => {
  it("is owned by CI, release, and user documentation", () => {
    const runner = repositoryFile("scripts/run-http-integration.sh");
    const packageJson = JSON.parse(repositoryFile("package.json")) as {
      scripts?: Record<string, string>;
    };
    expectImmutableFerricStoreImages(runner);
    for (const required of [
      "FERRICSTORE_HTTP_TLS_ENABLED=true",
      "FERRICSTORE_USERNAME",
      "FERRICSTORE_PASSWORD",
      "FERRICSTORE_CA_FILE",
      "@sha256:",
      "chmod 700",
      "chmod 600",
      'rm -f "$tls_dir/ca.key"',
      "source=$tls_dir/server.key,target=/tls/server.key,readonly",
      "sdk-http-denied",
      "ACL authorization probe unexpectedly allowed SET",
      "unauthenticated HTTP request returned",
      "npm run test:integration -- --exclude tests/integration/deployment.test.ts"
    ]) {
      expect(runner).toContain(required);
    }
    expect(packageJson.scripts?.["test:integration"]).toBe(
      "vitest run tests/integration --no-file-parallelism"
    );

    for (const workflow of [".github/workflows/test.yml", ".github/workflows/release.yml"]) {
      const contents = repositoryFile(workflow);
      expect(contents).toContain("npm run test:integration:http");
      expect(contents).toContain("@sha256:");
      expectImmutableFerricStoreImages(contents);
    }

    const guide = repositoryFile("docs/development.md");
    expect(guide).toContain("test:integration:http");
    expect(guide).toContain("FERRICSTORE_CA_FILE");
  });
});

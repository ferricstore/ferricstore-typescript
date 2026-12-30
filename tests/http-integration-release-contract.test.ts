import { readFileSync } from "node:fs";
import { describe, expect, it } from "vitest";

function repositoryFile(path: string): string {
  return readFileSync(new URL(`../${path}`, import.meta.url), "utf8");
}

function expectNoLegacyServerImages(contents: string): void {
  expect(contents).not.toContain("quay.io/ferricstore/ferricstore");
  expect(contents).not.toContain("ghcr.io/ferricstore/ferricstore");
}

describe("TLS HTTP release gate", () => {
  it("is owned by CI, release, and user documentation", () => {
    const runner = repositoryFile("scripts/run-http-integration.sh");
    const ensure = repositoryFile("scripts/ensure-ferricstore2.sh");
    const packageJson = JSON.parse(repositoryFile("package.json")) as {
      scripts?: Record<string, string>;
    };
    expectNoLegacyServerImages(runner);
    expect(ensure).toContain('VERSION="0.2.17"');
    for (const required of [
      "ensure-ferricstore2.sh",
      "--http-tls-enabled true",
      "--http-tls-cert-file",
      "--http-tls-key-file",
      "FERRICSTORE_USERNAME",
      "FERRICSTORE_PASSWORD",
      "FERRICSTORE_CA_FILE",
      'http2="${FERRICSTORE_HTTP2:-false}"',
      "chmod 700",
      "chmod 600",
      'rm -f "$tls_dir/ca.key"',
      "sdk-http-denied",
      "ACL authorization probe unexpectedly allowed FLOW.CREATE",
      "unauthenticated HTTP request returned",
      "--exclude tests/integration/deployment.test.ts"
    ]) {
      expect(runner).toContain(required);
    }
    expect(packageJson.scripts?.["test:integration"]).toBe(
      "vitest run tests/integration --no-file-parallelism"
    );

    for (const workflow of [".github/workflows/test.yml", ".github/workflows/release.yml"]) {
      const contents = repositoryFile(workflow);
      expect(contents).toContain("npm run test:integration:http");
      expectNoLegacyServerImages(contents);
    }

    const guide = repositoryFile("docs/development.md");
    expect(guide).toContain("test:integration:http");
    expect(guide).toContain("FERRICSTORE_CA_FILE");
  });
});

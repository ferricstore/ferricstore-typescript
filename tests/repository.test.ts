import { existsSync, readFileSync, readdirSync } from "node:fs";
import { fileURLToPath } from "node:url";
import ts from "typescript";
import { describe, expect, it } from "vitest";

const repositoryRoot = fileURLToPath(new URL("..", import.meta.url));
const minimumServerVersion = "0.2.17";
const embeddedPackageVersion = "0.2.17";
const testedServerVersion = "0.2.18";
const pinnedChecksums = [
  "1f449163c59319009c25c954e3423054a566e8f7dda78babc8de8909a4e04c8f",
  "086a38b4b6a617616622cc5a0e29df852d7de63277d9c4199b7637f6b612b4f6",
  "8f6d7c9275af33820c7b7114ee5f01e990eb3c36a37e7f568ebf6cd5e53524aa",
  "807edc74bd1a634d4aa0c3ac1ace9e0cff81513aa2ae1108861305c1c7fdbe6c"
] as const;

function workflowJob(source: string, name: string): string {
  const lines = source.split("\n");
  const start = lines.findIndex((line) => line === `  ${name}:`);
  if (start < 0) return "";
  const end = lines.findIndex((line, index) => index > start && /^ {2}[a-zA-Z0-9_-]+:$/.test(line));
  return lines.slice(start, end < 0 ? undefined : end).join("\n");
}

function testFiles(directory: string): string[] {
  return readdirSync(directory, { withFileTypes: true }).flatMap((entry) => {
    const path = `${directory}/${entry.name}`;
    if (entry.isDirectory()) return testFiles(path);
    return entry.isFile() && entry.name.endsWith(".ts") ? [path] : [];
  });
}

/** Lines that hold code: comments, doc comments and blank lines do not count. */
function codeLines(source: string): number {
  const file = ts.createSourceFile("module.ts", source, ts.ScriptTarget.Latest, true);
  const lines = new Set<number>();
  const visit = (node: ts.Node): void => {
    if (ts.isJSDoc(node)) return;
    const children = node.getChildren(file);
    children.forEach(visit);
    if (children.length > 0 || node.getWidth(file) === 0) return;
    const first = file.getLineAndCharacterOfPosition(node.getStart(file)).line;
    const last = file.getLineAndCharacterOfPosition(node.end).line;
    for (let line = first; line <= last; line += 1) lines.add(line);
  };
  visit(file);
  return lines.size;
}

describe("release workflow", () => {
  it("gates npm publishing on live ferricstore2 integration tests", () => {
    const source = readFileSync(`${repositoryRoot}/.github/workflows/release.yml`, "utf8");
    const isolated = readFileSync(
      `${repositoryRoot}/scripts/run-isolated-integration.mjs`,
      "utf8"
    );
    const integration = workflowJob(source, "integration");
    const npm = workflowJob(source, "npm");

    expect(integration).toContain("npm run test:integration:isolated");
    expect(isolated).toContain("ensure-ferricstore2.sh");
    expect(isolated).toContain("wait-for-ferricstore.mjs");
    for (const file of [
      "tests/integration/live.test.ts",
      "tests/integration/live-examples.test.ts",
      "tests/integration/live-big-payloads.test.ts",
      "tests/integration/live-claim-preference.test.ts",
      "tests/integration/live-compact-codecs.test.ts",
      "tests/integration/live-crashed-state.test.ts",
      "tests/integration/live-durable-step.test.ts",
      "tests/integration/live-embedded.test.ts",
      "tests/integration/live-flow-release.test.ts",
      "tests/integration/live-push-delivery.test.ts",
      "tests/integration/live-query.test.ts",
      "tests/integration/live-retention.test.ts",
      "tests/integration/live-rewind-reason.test.ts",
      "tests/integration/live-store-flow.test.ts",
      "tests/integration/live-temporary-logins.test.ts",
      "tests/integration/live-v0-2-18.test.ts",
      "tests/integration/live-governance-workflow.test.ts"
    ]) {
      expect(isolated).toContain(file);
    }
    expect(npm).toMatch(
      /needs:\s*\[integration, authenticated-integration, http-integration\]/u
    );
    expect(npm).toContain("Verify release tag and checkout");
    expect(npm).toContain("package_version");
    expect(npm).toContain("expected_tag");
    expect(npm).toContain("GITHUB_REF_NAME");
    expect(npm).toContain("GITHUB_SHA");
    expect(npm).toContain("git rev-parse HEAD");
    expect(npm).not.toContain(".verification.verified");
    expect(npm).not.toContain("GPG");
    const tagGuard = npm.indexOf("Verify release tag and checkout");
    const publish = npm.indexOf('npm publish "${tarball}" --provenance --access public');
    expect(tagGuard).toBeGreaterThanOrEqual(0);
    expect(publish).toBeGreaterThan(tagGuard);
    expect(npm).toContain('npm view "${package_name}@${package_version}" dist.integrity');
    expect(npm).toContain("registry_integrity");
    expect(npm).toContain("local_integrity");
    expect(npm).toContain("E404");
    expect(npm).toContain("already published with matching integrity");
    expect(source).toContain("group: release-${{ github.ref }}");
    expect(source).toContain("cancel-in-progress: false");
  });

  it("links the adapter API to rendered package documentation", () => {
    const readme = readFileSync(`${repositoryRoot}/README.md`, "utf8");
    expect(readme).toContain("https://unpkg.com/@ferricstore/ferricstore/docs/agent-api/modules.html");
    expect(readme).not.toContain("github.com/ferricstore/ferricstore-typescript/blob/main/docs/agent-api");
  });

  it("pins third-party actions and grants write permissions only to the job that needs them", () => {
    const source = readFileSync(`${repositoryRoot}/.github/workflows/release.yml`, "utf8");
    const preJobs = source.slice(0, source.indexOf("jobs:"));
    const integration = workflowJob(source, "integration");
    const npm = workflowJob(source, "npm");
    const release = workflowJob(source, "release");
    const actions = [...source.matchAll(/^\s*- uses:\s*([^\s#]+)/gm)].flatMap((match) =>
      match[1] == null ? [] : [match[1]]
    );

    expect(preJobs).not.toMatch(/^permissions:/m);
    expect(integration).toMatch(/permissions:\s+contents: read/);
    expect(integration).not.toContain("write");
    expect(npm).toMatch(/permissions:\s+contents: read\s+id-token: write/);
    expect(npm).not.toContain("action-gh-release");
    expect(release).toMatch(/needs:\s+npm/);
    expect(release).toMatch(/permissions:\s+contents: write/);
    expect(release).not.toContain("id-token: write");
    expect(release).toContain("softprops/action-gh-release@");
    expect(actions.length).toBeGreaterThan(0);
    expect(actions.every((action) => /^[^@]+@[0-9a-f]{40}$/.test(action))).toBe(true);
  });
});

describe("ferricstore2 CI contract", () => {
  it("declares the ferricstore2 server contract while retaining native wire v1", () => {
    const metadata = JSON.parse(readFileSync(`${repositoryRoot}/package.json`, "utf8")) as {
      ferricstore?: { minimumServerVersion?: string; nativeProtocolVersion?: number };
      version?: string;
    };
    const manifest = JSON.parse(
      readFileSync(`${repositoryRoot}/src/native-protocol-manifest.json`, "utf8")
    ) as { magic?: string; requestVersion?: number };

    expect(metadata.version).toBe("0.26.0");
    expect(metadata.ferricstore).toEqual({
      minimumServerVersion,
      nativeProtocolVersion: 1
    });
    expect(manifest).toMatchObject({ magic: "FSNP", requestVersion: 1 });
  });

  it("pins ferricstore2 release downloads with SHA-256 checksums across all supported platforms", () => {
    const ensure = readFileSync(`${repositoryRoot}/scripts/ensure-ferricstore2.sh`, "utf8");

    expect(ensure).toContain(`VERSION="${testedServerVersion}"`);
    for (const platform of ["linux-x64", "linux-arm64", "darwin-arm64", "darwin-x64"]) {
      expect(ensure).toContain(platform);
    }
    for (const checksum of pinnedChecksums) {
      expect(ensure).toContain(checksum);
    }
  });

  it("runs live integration against ferricstore2 across Node 22 and 24 without legacy Docker images", () => {
    for (const workflow of ["test.yml", "release.yml"]) {
      const source = readFileSync(`${repositoryRoot}/.github/workflows/${workflow}`, "utf8");
      const integration = workflowJob(source, "integration");

      expect(source).not.toContain("quay.io/ferricstore");
      expect(source).not.toContain("ghcr.io/ferricstore");
      expect(source).not.toContain("docker compose");
      expect(source).not.toContain("core-routing-parity");
      expect(integration).toContain(`ferricstore2-${testedServerVersion}`);
      expect(integration).toContain("22.22.0");
      expect(integration).toContain("24.x");
      expect(integration).toContain(`@ferricstore/ferricstore2@${embeddedPackageVersion}`);
      expect(integration).toContain("tests/integration/documentation-examples.test.ts");
    }
  });

  it("compares generated TypeDoc output without depending on zlib bytes", () => {
    const metadata = JSON.parse(readFileSync(`${repositoryRoot}/package.json`, "utf8")) as {
      scripts?: Record<string, string>;
    };
    const guardPath = `${repositoryRoot}/scripts/check-generated-docs.mjs`;
    const agentTypedoc = JSON.parse(readFileSync(`${repositoryRoot}/typedoc.agent.json`, "utf8")) as {
      entryPoints?: string[];
      out?: string;
    };

    expect(metadata.scripts?.docs).toContain("typedoc.agent.json");
    expect(metadata.scripts?.["docs:check"]).toContain("scripts/check-generated-docs.mjs");
    expect(existsSync(guardPath)).toBe(true);
    expect(agentTypedoc.entryPoints).toEqual(["src/langgraph.ts", "src/openai-agents.ts"]);
    expect(agentTypedoc.out).toBe("docs/agent-api");
    if (!existsSync(guardPath)) return;

    const guard = readFileSync(guardPath, "utf8");
    expect(guard).toContain("inflateSync");
    expect(guard).toContain("git show");
    expect(guard).toContain("docs/agent-api");
    for (const asset of ["hierarchy.js", "navigation.js", "search.js"]) {
      expect(guard).toContain(asset);
    }
  });

  it("shares readiness framing constants with the SDK protocol manifest", () => {
    const protocol = readFileSync(`${repositoryRoot}/src/protocol-constants.ts`, "utf8");
    const readiness = readFileSync(`${repositoryRoot}/scripts/wait-for-ferricstore.mjs`, "utf8");

    expect(protocol).toContain('from "./native-protocol-manifest.json"');
    expect(readiness).toContain('from "../src/native-protocol-manifest.json"');
  });

  it("waits for native startup, ACL WHOAMI, and shard topology before starting integration tests", () => {
    const readiness = readFileSync(`${repositoryRoot}/scripts/wait-for-ferricstore.mjs`, "utf8");

    expect(readiness).toContain("const OP_COMMAND_EXEC = 0x0100");
    expect(readiness).toContain("const OP_SHARDS = 0x0007");
    expect(readiness).toContain("const REQUIRED_READY_SAMPLES = 3");
    expect(readiness).toContain('command: "ACL"');
    expect(readiness).toContain('args: ["WHOAMI"]');
    expect(readiness).toContain("sendRequest(socket, OP_SHARDS");
    expect(readiness).toContain('field(capabilities, "flow_query")');
    expect(readiness).toContain('"ferric.flow.query.request/v1"');
  });

  it("grants native bootstrap controls to the scoped query integration user", () => {
    const deployment = readFileSync(
      `${repositoryRoot}/tests/integration/deployment.test.ts`,
      "utf8"
    );

    for (const command of ["shards", "subscribe_events", "flow.query", "flow.query.explain"]) {
      expect(deployment).toContain(`"+${command}"`);
    }
  });

  it("executes the scoped query ACL case in an authenticated integration job", () => {
    const workflow = readFileSync(`${repositoryRoot}/.github/workflows/test.yml`, "utf8");
    const releaseWorkflow = readFileSync(
      `${repositoryRoot}/.github/workflows/release.yml`,
      "utf8"
    );
    const job = workflowJob(workflow, "authenticated-integration");
    const releaseJob = workflowJob(releaseWorkflow, "authenticated-integration");
    const authRunner = readFileSync(
      `${repositoryRoot}/scripts/run-auth-integration.sh`,
      "utf8"
    );
    const bootstrap = readFileSync(
      `${repositoryRoot}/scripts/bootstrap-integration-auth.mjs`,
      "utf8"
    );

    for (const authenticatedJob of [job, releaseJob]) {
      expect(authenticatedJob).toContain("npm run test:integration:auth");
      expect(authenticatedJob).toContain("FERRICSTORE_AUTH_PASSWORD:");
    }
    expect(authRunner).toContain("ensure-ferricstore2.sh");
    expect(authRunner).toContain("bootstrap-integration-auth.mjs");
    expect(authRunner).toContain("npm run test:integration:deployment");
    expect(bootstrap).toContain('await bootstrapClient.aclSetUser("default"');
    expect(bootstrap).toContain('nativeOptions: { password, username: "default" }');
    expect(bootstrap).toContain("await authenticatedClient.ping()");
    expect(bootstrap).toContain("await authenticatedClient.aclSave()");
  });
});

describe("workflow supply-chain security", () => {
  it("rejects high-severity dependency advisories in the package job", () => {
    const testWorkflow = readFileSync(
      `${repositoryRoot}/.github/workflows/test.yml`,
      "utf8"
    );
    const releaseWorkflow = readFileSync(
      `${repositoryRoot}/.github/workflows/release.yml`,
      "utf8"
    );

    const audit = "node scripts/audit-dependencies.mjs";
    expect(workflowJob(testWorkflow, "package")).toContain(audit);
    expect(workflowJob(releaseWorkflow, "npm")).toContain(audit);
    const auditScript = readFileSync(`${repositoryRoot}/scripts/audit-dependencies.mjs`, "utf8");
    expect(auditScript).toContain('"npm@11.6.2", "audit", "--json"');
    expect(auditScript).toContain('new Set(["high", "critical"])');
  });

  it("pins every third-party action in every workflow", () => {
    const workflowDirectory = `${repositoryRoot}/.github/workflows`;
    const mutableActions = readdirSync(workflowDirectory)
      .filter((name) => /\.ya?ml$/u.test(name))
      .flatMap((name) => {
        const source = readFileSync(`${workflowDirectory}/${name}`, "utf8");
        return [...source.matchAll(/^\s*- uses:\s*([^\s#]+)/gmu)].flatMap((match) => {
          const action = match[1];
          return action == null || /^[^@]+@[0-9a-f]{40}$/u.test(action)
            ? []
            : [{ action, workflow: name }];
        });
      });

    expect(mutableActions).toEqual([]);
  });
});

describe("source architecture", () => {
  it("does not construct reserved Flow storage keys for topology routing", () => {
    const routing = readFileSync(`${repositoryRoot}/src/topology-routing.ts`, "utf8");
    expect(routing).not.toMatch(/`f:\{(?:f|fa):/u);
  });

  it("counts code, not comments, when it measures a module", () => {
    expect(codeLines([
      "/** Doc comment",
      " *  of two lines. */",
      "export const text = `one",
      "two`; // comment after code",
      "",
      "// comment",
      "export function call(): void {",
      "  /* inside */",
      "}"
    ].join("\n"))).toBe(4);
  });

  it("keeps hand-maintained modules at or below 450 lines of code", () => {
    const sourceDirectory = `${repositoryRoot}/src`;
    const oversized = readdirSync(sourceDirectory)
      .filter((name) => name.endsWith(".ts"))
      .map((name) => ({
        lines: codeLines(readFileSync(`${sourceDirectory}/${name}`, "utf8")),
        name
      }))
      .filter(({ lines }) => lines > 450);

    expect(oversized).toEqual([]);
  });

  it("keeps test modules at or below 1,200 lines", () => {
    const testDirectory = `${repositoryRoot}/tests`;
    const oversized = testFiles(testDirectory)
      .map((path) => ({
        lines: readFileSync(path, "utf8").split(/\r?\n/u).length,
        name: path.slice(testDirectory.length + 1)
      }))
      .filter(({ lines }) => lines > 1_200);

    expect(oversized).toEqual([]);
  });

  it("keeps Flow protocol codecs below the core protocol dependency boundary", () => {
    const flowProtocol = readFileSync(`${repositoryRoot}/src/protocol-flow.ts`, "utf8");

    expect(flowProtocol).not.toMatch(/from\s+["']\.\/protocol\.js["']/u);
  });

  it("keeps cross-cutting command classifications in one catalog", () => {
    const catalogPath = `${repositoryRoot}/src/command-metadata.ts`;
    expect(existsSync(catalogPath)).toBe(true);
    if (!existsSync(catalogPath)) return;

    const catalog = readFileSync(catalogPath, "utf8");
    const client = readFileSync(`${repositoryRoot}/src/client.ts`, "utf8");
    const protocol = readFileSync(`${repositoryRoot}/src/protocol.ts`, "utf8");
    const topology = readFileSync(`${repositoryRoot}/src/topology.ts`, "utf8");
    for (const name of [
      "safeAutoBatchCommands",
      "connectionPinnedCommands",
      "connectionBlockingCommands",
      "firstKeyCommands",
      "typeScopedFlowCommands"
    ]) {
      expect(catalog, name).toContain(`export const ${name}`);
      expect(client, name).not.toContain(`const ${name}`);
      expect(protocol, name).not.toContain(`const ${name}`);
      expect(topology, name).not.toContain(`const ${name}`);
    }
  });
});

import { spawn } from "node:child_process";
import { chmodSync, mkdirSync, mkdtempSync, writeFileSync } from "node:fs";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";

import { PLATFORMS } from "../scripts/build-ferricstore2-packages.mjs";
import { waitForPlatforms } from "../scripts/wait-for-ferricstore2-platforms.mjs";

const PUBLISH_SCRIPT = fileURLToPath(new URL("../scripts/publish-ferricstore2-packages.sh", import.meta.url));
const META = "@ferricstore/ferricstore2";
const PLATFORM_NAMES = PLATFORMS.map(({ platform }) => `${META}-${platform}`);
const ABBREVIATED = "application/vnd.npm.install-v1+json";
const FULL = "application/json";

type RegistryEvent =
  | { readonly kind: "listing"; readonly name: string; readonly accept: string; readonly listed: boolean }
  | { readonly kind: "publish"; readonly name: string };

/** Whether npm's listing of `name` in the `accept` form has the new version at its `request`-th fetch (from 1). */
type Listed = (name: string, accept: string, request: number) => boolean;

interface StubRegistry {
  readonly url: string;
  readonly events: RegistryEvent[];
  close(): Promise<void>;
}

/**
 * npm's registry as the publish run sees it. It serves package listings and
 * takes the fake npm's publish reports, so both land in one ordered list.
 */
async function stubRegistry(version: string, listed: Listed): Promise<StubRegistry> {
  const events: RegistryEvent[] = [];
  const requests = new Map<string, number>();
  const server = createServer((request, response) => {
    const url = new URL(request.url ?? "/", "http://registry");
    if (url.pathname === "/-/publish") {
      events.push({ kind: "publish", name: url.searchParams.get("name") ?? "" });
      response.end("{}");
      return;
    }
    const name = decodeURIComponent(url.pathname.slice(1));
    const accept = request.headers.accept ?? "";
    const key = `${name} ${accept}`;
    const count = (requests.get(key) ?? 0) + 1;
    requests.set(key, count);
    const hasVersion = listed(name, accept, count);
    events.push({ kind: "listing", name, accept, listed: hasVersion });
    const versions: Record<string, unknown> = { "0.0.1": { name, version: "0.0.1" } };
    if (hasVersion) versions[version] = { name, version };
    response.setHeader("content-type", "application/json");
    response.end(JSON.stringify({ name, "dist-tags": { latest: hasVersion ? version : "0.0.1" }, versions }));
  });
  await new Promise<void>((ready) => server.listen(0, "127.0.0.1", ready));
  const { port } = server.address() as AddressInfo;
  return {
    url: `http://127.0.0.1:${port}`,
    events,
    close: () => new Promise<void>((closed) => server.close(() => { closed(); }))
  };
}

/** The built packages, and an `npm` that reports each publish to the stub registry. */
function publishWorkspace(version: string): { readonly cwd: string; readonly bin: string } {
  const cwd = mkdtempSync(join(tmpdir(), "ferricstore2-publish-"));
  for (const name of [...PLATFORM_NAMES, META]) {
    const dir = join(cwd, "packages", name.slice("@ferricstore/".length));
    mkdirSync(dir, { recursive: true });
    writeFileSync(join(dir, "package.json"), JSON.stringify({ name, version }));
  }
  const bin = join(cwd, "bin");
  mkdirSync(bin);
  writeFileSync(join(bin, "fake-npm.mjs"), `import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
const [command, ...args] = process.argv.slice(2);
const nameIn = (dir) => JSON.parse(readFileSync(join(dir, "package.json"), "utf8")).name;
if (command === "pack") {
  const name = nameIn(".");
  console.log(JSON.stringify([{ filename: name.slice(1).replace("/", "-") + ".tgz", integrity: "sha512-" + name }]));
} else if (command === "view") {
  console.error("npm error code E404");
  process.exit(1);
} else if (command === "publish") {
  await fetch(process.env.FAKE_REGISTRY + "/-/publish?name=" + encodeURIComponent(nameIn(dirname(args[0]))));
} else {
  console.error("fake npm: unexpected command " + command);
  process.exit(2);
}
`);
  writeFileSync(join(bin, "npm"), `#!/usr/bin/env bash\nexec node "$(dirname "$0")/fake-npm.mjs" "$@"\n`);
  chmodSync(join(bin, "npm"), 0o755);
  return { cwd, bin };
}

/** Runs the workflow's publish step against the stub registry, polling every 5 ms for at most `timeoutMs`. */
function runPublish(version: string, registry: StubRegistry, timeoutMs: number): Promise<{ readonly code: number | null; readonly output: string }> {
  const { cwd, bin } = publishWorkspace(version);
  const child = spawn("bash", [PUBLISH_SCRIPT, version], {
    cwd,
    env: {
      ...process.env,
      PATH: `${bin}:${process.env.PATH ?? ""}`,
      FAKE_REGISTRY: registry.url,
      FERRICSTORE2_REGISTRY: registry.url,
      FERRICSTORE2_WAIT_INTERVAL_MS: "5",
      FERRICSTORE2_WAIT_TIMEOUT_MS: String(timeoutMs)
    }
  });
  let output = "";
  child.stdout.on("data", (chunk: Buffer) => { output += chunk.toString(); });
  child.stderr.on("data", (chunk: Buffer) => { output += chunk.toString(); });
  return new Promise((done) => child.on("close", (code) => { done({ code, output }); }));
}

const published = (events: readonly RegistryEvent[]) =>
  events.filter((event) => event.kind === "publish").map((event) => event.name);

describe("publishing the ferricstore2 packages", () => {
  it("publishes @ferricstore/ferricstore2 only once npm lists each platform package at the new version", async () => {
    const lagging = `${META}-darwin-arm64`;
    const registry = await stubRegistry("0.1.8", (name, _accept, request) => name !== lagging || request >= 3);
    try {
      const { code, output } = await runPublish("0.1.8", registry, 10_000);

      expect(code, output).toBe(0);
      expect(published(registry.events)).toEqual([...PLATFORM_NAMES, META]);
      const metaAt = registry.events.findIndex((event) => event.kind === "publish" && event.name === META);
      const before = registry.events.slice(0, metaAt);
      for (const name of PLATFORM_NAMES) {
        for (const accept of [ABBREVIATED, FULL]) {
          expect(before, `${name} ${accept}`).toContainEqual({ kind: "listing", name, accept, listed: true });
        }
      }
      expect(before).toContainEqual({ kind: "listing", name: lagging, accept: FULL, listed: false });
    } finally {
      await registry.close();
    }
  }, 30_000);

  it("fails without publishing @ferricstore/ferricstore2 when npm never lists a platform package, naming it", async () => {
    const missing = `${META}-darwin-x64`;
    const registry = await stubRegistry("0.1.8", (name) => name !== missing);
    try {
      const { code, output } = await runPublish("0.1.8", registry, 200);

      expect(code).not.toBe(0);
      expect(published(registry.events)).toEqual(PLATFORM_NAMES);
      expect(output).toContain(missing);
      expect(output).toContain("0.1.8");
      expect(output).not.toContain(`${META}-darwin-arm64 (`);
    } finally {
      await registry.close();
    }
  });
});

interface Fetched {
  readonly url: string;
  readonly accept: string;
  readonly at: number;
}

/**
 * A fetch of npm's registry on a fake clock: `answer` gives each listing's
 * reply (a version list, an HTTP status, or a thrown error) at the time asked.
 */
function fakeNpm(answer: (name: string, accept: string, at: number) => readonly string[] | number | Error) {
  let clock = 0;
  const fetched: Fetched[] = [];
  const sleeps: number[] = [];
  const logged: string[] = [];
  const options = {
    now: () => clock,
    sleep: async (ms: number) => { sleeps.push(ms); clock += ms; },
    log: (line: string) => { logged.push(line); },
    fetch: async (url: string, init: { readonly headers: { readonly accept: string } }) => {
      fetched.push({ url, accept: init.headers.accept, at: clock });
      const name = decodeURIComponent(url.slice("https://registry.npmjs.org/".length));
      const reply = answer(name, init.headers.accept, clock);
      if (reply instanceof Error) throw reply;
      if (typeof reply === "number") return new Response("{}", { status: reply });
      return Response.json({ name, versions: Object.fromEntries(reply.map((version) => [version, { name, version }])) });
    }
  };
  return { options, fetched, sleeps, logged, clock: () => clock };
}

describe("waiting for npm to list the platform packages", () => {
  it("checks both listings of each platform package every 15 s until they list the version", async () => {
    const npm = fakeNpm((_name, _accept, at) => (at >= 30_000 ? ["0.1.7", "0.1.8"] : ["0.1.7"]));

    await waitForPlatforms("0.1.8", npm.options);

    expect(npm.sleeps).toEqual([15_000, 15_000]);
    const first = npm.fetched.filter(({ at }) => at === 0);
    expect(first.map(({ url, accept }) => `${url} ${accept}`).sort()).toEqual(
      PLATFORMS.flatMap(({ platform }) => [
        `https://registry.npmjs.org/@ferricstore%2fferricstore2-${platform} ${FULL}`,
        `https://registry.npmjs.org/@ferricstore%2fferricstore2-${platform} ${ABBREVIATED}`
      ]).sort()
    );
  });

  it("keeps checking only the listing that lags, until it lists the version", async () => {
    const lagging = `${META}-linux-arm64`;
    const npm = fakeNpm((name, accept, at) =>
      name === lagging && accept === FULL && at < 45_000 ? ["0.1.7"] : ["0.1.7", "0.1.8"]
    );

    await waitForPlatforms("0.1.8", npm.options);

    expect(npm.clock()).toBe(45_000);
    expect(npm.logged.at(0)).toBe(
      "npm does not list 0.1.8 yet for @ferricstore/ferricstore2-linux-arm64 (full); checking again in 15 s."
    );
    const later = npm.fetched.filter(({ at }) => at > 0);
    expect(later.map(({ url, accept }) => `${url} ${accept}`)).toEqual(
      Array.from({ length: 3 }, () => `https://registry.npmjs.org/@ferricstore%2fferricstore2-linux-arm64 ${FULL}`)
    );
  });

  it("gives up after 20 minutes, naming each listing npm still lacks", async () => {
    const npm = fakeNpm((name, accept) =>
      name === `${META}-darwin-x64` || (name === `${META}-linux-x64` && accept === FULL) ? ["0.1.7"] : ["0.1.8"]
    );

    const waited = waitForPlatforms("0.1.8", npm.options);

    await expect(waited).rejects.toThrow(
      "npm still does not list 0.1.8 for @ferricstore/ferricstore2-darwin-x64 (abbreviated, full), @ferricstore/ferricstore2-linux-x64 (full) after 1200 s."
    );
    expect(npm.clock()).toBe(20 * 60_000);
    expect(npm.sleeps.every((ms) => ms === 15_000)).toBe(true);
    expect(npm.fetched.at(-1)?.at).toBe(20 * 60_000);
  });

  it("counts a failed request or another status as not listed yet", async () => {
    const npm = fakeNpm((_name, _accept, at) =>
      at === 0 ? new TypeError("fetch failed") : at === 15_000 ? 503 : at === 30_000 ? 404 : ["0.1.8"]
    );

    await waitForPlatforms("0.1.8", npm.options);

    expect(npm.clock()).toBe(45_000);
  });

  it("refuses a version that is not X.Y.Z", async () => {
    await expect(waitForPlatforms("v0.1.8", fakeNpm(() => []).options)).rejects.toThrow(/X\.Y\.Z/);
  });
});

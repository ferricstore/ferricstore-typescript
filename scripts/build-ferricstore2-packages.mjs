#!/usr/bin/env node
// Builds the npm packages that carry the ferricstore2 node binary from one
// ferricstore2 GitHub release: one package a platform
// (@ferricstore/ferricstore2-<platform>-<arch>, its os and cpu set so npm
// installs only the matching one) and @ferricstore/ferricstore2, which
// depends on all of them optionally. FerricStoreClient.embedded() finds the
// binary in the platform package, and so does the main package's command,
// `npx @ferricstore/ferricstore2`.
//
// Usage: node scripts/build-ferricstore2-packages.mjs <version> <assets-dir> <out-dir>
// <assets-dir> holds ferricstore2-v<version>-<platform>.tar.gz for each platform.
import { execFileSync } from "node:child_process";
import { chmodSync, copyFileSync, mkdirSync, mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";

export const PLATFORMS = [
  { platform: "darwin-arm64", os: "darwin", cpu: "arm64" },
  { platform: "darwin-x64", os: "darwin", cpu: "x64" },
  { platform: "linux-arm64", os: "linux", cpu: "arm64" },
  { platform: "linux-x64", os: "linux", cpu: "x64" }
];

// npm provenance requires the repository the publishing workflow runs in; the
// binary itself comes from https://github.com/ferricstore/ferricstore2.
const REPOSITORY = { type: "git", url: "git+https://github.com/ferricstore/ferricstore-typescript.git" };
const HOMEPAGE = "https://github.com/ferricstore/ferricstore2";
const PLATFORM_NAMES = PLATFORMS.map(({ platform }) => platform).join(", ");

export function buildPackages(version, assetsDir, outDir) {
  if (!/^\d+\.\d+\.\d+$/u.test(version)) throw new Error(`version must be X.Y.Z, not ${version}`);
  const built = [];
  for (const { platform, os, cpu } of PLATFORMS) {
    const name = `@ferricstore/ferricstore2-${platform}`;
    const archive = join(assetsDir, `ferricstore2-v${version}-${platform}.tar.gz`);
    const unpacked = mkdtempSync(join(tmpdir(), "ferricstore2-package-"));
    execFileSync("tar", ["-xzf", archive, "-C", unpacked]);
    const source = join(unpacked, `ferricstore2-v${version}-${platform}`);
    const dir = join(outDir, `ferricstore2-${platform}`);
    mkdirSync(join(dir, "bin"), { recursive: true });
    copyFileSync(join(source, "ferricstore2"), join(dir, "bin", "ferricstore2"));
    chmodSync(join(dir, "bin", "ferricstore2"), 0o755);
    copyFileSync(join(source, "LICENSE"), join(dir, "LICENSE"));
    writeJson(join(dir, "package.json"), {
      name,
      version,
      description: `The ferricstore2 node binary for ${platform}.`,
      license: "Apache-2.0",
      repository: REPOSITORY,
      homepage: HOMEPAGE,
      os: [os],
      cpu: [cpu],
      // No `bin`: npm 10 removes the commands of the packages it skips, those
      // for other platforms, and with them one of the same name it keeps.
      files: ["bin/ferricstore2", "LICENSE"],
      preferUnplugged: true
    });
    writeFileSync(join(dir, "README.md"), `# ${name}\n\nThe ferricstore2 ${version} node binary for ${platform}. Install \`@ferricstore/ferricstore2\`, which picks this package on ${platform}.\n`);
    built.push(dir);
  }
  const meta = join(outDir, "ferricstore2");
  mkdirSync(meta, { recursive: true });
  writeJson(join(meta, "package.json"), {
    name: "@ferricstore/ferricstore2",
    version,
    description: "The ferricstore2 node binary for this platform, to run and for FerricStoreClient.embedded().",
    license: "Apache-2.0",
    repository: REPOSITORY,
    homepage: HOMEPAGE,
    main: "index.js",
    types: "index.d.ts",
    bin: { ferricstore2: "bin.js" },
    files: ["bin.js", "index.js", "index.d.ts"],
    optionalDependencies: Object.fromEntries(
      PLATFORMS.map(({ platform }) => [`@ferricstore/ferricstore2-${platform}`, version])
    )
  });
  writeFileSync(join(meta, "index.js"), `"use strict";
const { dirname, join } = require("node:path");

/** The path of the ferricstore2 binary installed for this platform. */
exports.binaryPath = function binaryPath() {
  const name = "@ferricstore/ferricstore2-" + process.platform + "-" + process.arch;
  return join(dirname(require.resolve(name + "/package.json")), "bin", "ferricstore2");
};
`);
  writeFileSync(join(meta, "bin.js"), `#!/usr/bin/env node
"use strict";
const { spawn } = require("node:child_process");
const { accessSync, constants } = require("node:fs");
const { binaryPath } = require("./index.js");

function fail(why) {
  console.error(why);
  process.exit(1);
}

let binary;
try {
  binary = binaryPath();
} catch {
  fail(
    "There is no ferricstore2 binary for " + process.platform + "-" + process.arch + " here. There are ones for " +
      "${PLATFORM_NAMES}, which npm installs unless told to leave optional packages out."
  );
}
try {
  accessSync(binary, constants.X_OK);
} catch (error) {
  fail("Could not run ferricstore2 (" + binary + "): " + (error instanceof Error ? error.message : String(error)));
}
if (typeof process.execve === "function") {
  // In place of this process: signals, standard input and the exit status are the node's.
  try {
    process.execve(binary, [binary, ...process.argv.slice(2)], process.env);
  } catch (error) {
    fail("Could not run ferricstore2 (" + binary + "): " + (error instanceof Error ? error.message : String(error)));
  }
}
let child;
let pendingSignal = null;
const handlers = ["SIGTERM", "SIGINT", "SIGHUP"].map((signal) => {
  const handler = () => {
    if (!child) {
      pendingSignal = signal;
      return;
    }
    if (child.exitCode == null && child.signalCode == null) {
      try {
        child.kill(signal);
      } catch {
        // The child may have already exited.
      }
    }
  };
  process.on(signal, handler);
  return [signal, handler];
});
const cleanup = () => {
  for (const [signal, handler] of handlers) process.off(signal, handler);
};
child = spawn(binary, process.argv.slice(2), { stdio: "inherit" });
if (pendingSignal && child.exitCode == null && child.signalCode == null) {
  try {
    child.kill(pendingSignal);
  } catch {
    // The child may have already exited.
  }
}
child.on("error", (error) => {
  cleanup();
  fail("Could not run ferricstore2 (" + binary + "): " + error.message);
});
child.on("exit", (code, signal) => {
  cleanup();
  if (signal) {
    process.kill(process.pid, signal);
    return;
  }
  process.exit(code ?? 1);
});
`);
  chmodSync(join(meta, "bin.js"), 0o755);
  writeFileSync(join(meta, "index.d.ts"), "/** The path of the ferricstore2 binary installed for this platform. */\nexport declare function binaryPath(): string;\n");
  writeFileSync(join(meta, "README.md"), `# @ferricstore/ferricstore2\n\nThe ferricstore2 node binary. Run a node with\n\n\`\`\`sh\nnpx @ferricstore/ferricstore2 --data-dir ./data\n\`\`\`\n\nor from an application with \`FerricStoreClient.embedded()\` in \`@ferricstore/ferricstore\`. npm installs the package for this platform only (${PLATFORM_NAMES}).\n`);
  built.push(meta);
  return built;
}

function writeJson(path, value) {
  writeFileSync(path, `${JSON.stringify(value, null, 2)}\n`);
}

if (process.argv[1] != null && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const [version, assetsDir, outDir] = process.argv.slice(2);
  if (version == null || assetsDir == null || outDir == null) {
    console.error("usage: build-ferricstore2-packages.mjs <version> <assets-dir> <out-dir>");
    process.exit(2);
  }
  for (const dir of buildPackages(version, assetsDir, outDir)) console.log(dir);
}

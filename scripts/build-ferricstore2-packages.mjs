#!/usr/bin/env node
// Builds the npm packages that carry the ferricstore2 node binary from one
// ferricstore2 GitHub release: one package a platform
// (@ferricstore/ferricstore2-<platform>-<arch>, its os and cpu set so npm
// installs only the matching one) and @ferricstore/ferricstore2, which
// depends on all of them optionally. FerricStoreClient.embedded() finds the
// binary in the platform package.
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
      bin: { ferricstore2: "bin/ferricstore2" },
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
    description: "The ferricstore2 node binary for this platform, for FerricStoreClient.embedded().",
    license: "Apache-2.0",
    repository: REPOSITORY,
    homepage: HOMEPAGE,
    main: "index.js",
    types: "index.d.ts",
    files: ["index.js", "index.d.ts"],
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
  writeFileSync(join(meta, "index.d.ts"), "/** The path of the ferricstore2 binary installed for this platform. */\nexport declare function binaryPath(): string;\n");
  writeFileSync(join(meta, "README.md"), `# @ferricstore/ferricstore2\n\nThe ferricstore2 node binary, for \`FerricStoreClient.embedded()\` in \`@ferricstore/ferricstore\`. npm installs the package for this platform only (${PLATFORMS.map(({ platform }) => platform).join(", ")}).\n`);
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

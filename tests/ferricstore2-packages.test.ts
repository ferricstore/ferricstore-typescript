import { execFileSync } from "node:child_process";
import { mkdirSync, mkdtempSync, readFileSync, statSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it } from "vitest";

import { buildPackages, PLATFORMS } from "../scripts/build-ferricstore2-packages.mjs";

function readJson(path: string): Record<string, unknown> {
  return JSON.parse(readFileSync(path, "utf8")) as Record<string, unknown>;
}

/** Release archives as the ferricstore2 release workflow attaches them. */
function fakeRelease(version: string): string {
  const assets = mkdtempSync(join(tmpdir(), "ferricstore2-assets-"));
  for (const { platform } of PLATFORMS) {
    const name = `ferricstore2-v${version}-${platform}`;
    const dir = join(assets, name);
    mkdirSync(dir);
    writeFileSync(join(dir, "ferricstore2"), `binary for ${platform}`);
    writeFileSync(join(dir, "LICENSE"), "Apache License");
    execFileSync("tar", ["-czf", join(assets, `${name}.tar.gz`), "-C", assets, name]);
  }
  return assets;
}

describe("ferricstore2 npm packages", () => {
  it("builds one package a platform with its binary, and a package depending on them all", () => {
    const out = mkdtempSync(join(tmpdir(), "ferricstore2-packages-"));
    const dirs = buildPackages("0.1.0", fakeRelease("0.1.0"), out);

    expect(dirs).toHaveLength(5);
    const linux = readJson(join(out, "ferricstore2-linux-x64", "package.json"));
    expect(linux).toMatchObject({
      name: "@ferricstore/ferricstore2-linux-x64",
      version: "0.1.0",
      os: ["linux"],
      cpu: ["x64"],
      bin: { ferricstore2: "bin/ferricstore2" }
    });
    const binary = join(out, "ferricstore2-linux-x64", "bin", "ferricstore2");
    expect(readFileSync(binary, "utf8")).toBe("binary for linux-x64");
    expect(statSync(binary).mode & 0o111).not.toBe(0);

    const meta = readJson(join(out, "ferricstore2", "package.json"));
    expect(meta.name).toBe("@ferricstore/ferricstore2");
    expect(meta.optionalDependencies).toEqual({
      "@ferricstore/ferricstore2-darwin-arm64": "0.1.0",
      "@ferricstore/ferricstore2-darwin-x64": "0.1.0",
      "@ferricstore/ferricstore2-linux-arm64": "0.1.0",
      "@ferricstore/ferricstore2-linux-x64": "0.1.0"
    });
  });

  it("refuses a version that is not X.Y.Z", () => {
    expect(() => buildPackages("v0.1.0", "/nowhere", "/nowhere")).toThrow(/X\.Y\.Z/);
  });
});

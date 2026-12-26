import { execFileSync, spawn, spawnSync } from "node:child_process";
import { chmodSync, cpSync, mkdirSync, mkdtempSync, readFileSync, statSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it } from "vitest";

import { buildPackages, PLATFORMS } from "../scripts/build-ferricstore2-packages.mjs";

function readJson(path: string): Record<string, unknown> {
  return JSON.parse(readFileSync(path, "utf8")) as Record<string, unknown>;
}

/** Release archives as the ferricstore2 release workflow attaches them. */
function fakeRelease(version: string, binary = (platform: string) => `binary for ${platform}`): string {
  const assets = mkdtempSync(join(tmpdir(), "ferricstore2-assets-"));
  for (const { platform } of PLATFORMS) {
    const name = `ferricstore2-v${version}-${platform}`;
    const dir = join(assets, name);
    mkdirSync(dir);
    writeFileSync(join(dir, "ferricstore2"), binary(platform));
    writeFileSync(join(dir, "LICENSE"), "Apache License");
    execFileSync("tar", ["-czf", join(assets, `${name}.tar.gz`), "-C", assets, name]);
  }
  return assets;
}

/** The packages as npm lays them out here, each node a shell script; the path of the command. */
function installed(script: string, without: string[] = []): string {
  const out = mkdtempSync(join(tmpdir(), "ferricstore2-packages-"));
  buildPackages("0.1.0", fakeRelease("0.1.0", () => `#!/bin/sh\n${script}\n`), out);
  const scope = join(mkdtempSync(join(tmpdir(), "ferricstore2-installed-")), "node_modules", "@ferricstore");
  for (const name of ["ferricstore2", `ferricstore2-${process.platform}-${process.arch}`]) {
    if (!without.includes(name)) cpSync(join(out, name), join(scope, name), { recursive: true });
  }
  const main = join(scope, "ferricstore2");
  const { bin } = readJson(join(main, "package.json")) as { bin?: Record<string, string> };
  const command = join(main, bin?.ferricstore2 ?? "no command");
  chmodSync(command, 0o755); // npm does, for a package's commands.
  return command;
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
      cpu: ["x64"]
    });
    // npm 10 removes the commands of the packages for other platforms, by name.
    for (const { platform } of PLATFORMS) {
      expect(readJson(join(out, `ferricstore2-${platform}`, "package.json"))).not.toHaveProperty("bin");
    }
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

  it("lists the command among the files of the package npx runs", () => {
    const out = mkdtempSync(join(tmpdir(), "ferricstore2-packages-"));
    buildPackages("0.1.0", fakeRelease("0.1.0"), out);
    const meta = readJson(join(out, "ferricstore2", "package.json"));
    expect(meta.bin).toEqual({ ferricstore2: "bin.js" });
    expect(meta.files).toContain("bin.js");
  });

  it("runs the node with the command's arguments, input and exit status", () => {
    const command = installed('printf "%s|" "$@"; cat; exit 7');
    const ran = spawnSync(command, ["--data-dir", "a b"], { encoding: "utf8", input: "typed" });
    expect(ran).toMatchObject({ status: 7, stdout: "--data-dir|a b|typed", stderr: "" });
  });

  it("falls back to spawn when process.execve is unavailable", () => {
    const command = installed('printf "%s|" "$@"; cat; exit 7');
    const preload = join(mkdtempSync(join(tmpdir(), "ferricstore2-no-execve-")), "disable-execve.cjs");
    writeFileSync(preload, "process.execve = undefined;\n");
    const ran = spawnSync(process.execPath, ["--require", preload, command, "--data-dir", "a b"], {
      encoding: "utf8",
      input: "typed"
    });
    expect(ran).toMatchObject({ status: 7, stdout: "--data-dir|a b|typed", stderr: "" });
  });

  it("forwards SIGTERM to the child instead of orphaning it when process.execve is unavailable", async () => {
    const command = installed("trap 'echo stopped; exit 0' TERM; echo $$; echo ready; while :; do sleep 0.05; done");
    const preload = join(mkdtempSync(join(tmpdir(), "ferricstore2-no-execve-term-")), "disable-execve.cjs");
    writeFileSync(preload, "process.execve = undefined;\n");
    const running = spawn(process.execPath, ["--require", preload, command], {
      stdio: ["ignore", "pipe", "inherit"]
    });
    let firstChildPid = 0;
    let told = "";
    let sentTerm = false;
    try {
      running.stdout.setEncoding("utf8").on("data", (text: string) => {
        told += text;
        const lines = told.split("\n");
        if (firstChildPid === 0 && lines.length > 1) {
          const parsed = Number.parseInt(lines[0] ?? "", 10);
          if (parsed > 0) firstChildPid = parsed;
        }
        if (!sentTerm && lines.includes("ready")) {
          sentTerm = true;
          running.kill("SIGTERM");
        }
      });
      const status = await new Promise((resolve) => running.on("close", resolve));
      expect({ status, lines: told.trim().split("\n").slice(1) }).toEqual({
        status: 0,
        lines: ["ready", "stopped"]
      });
    } finally {
      if (running.exitCode == null && running.signalCode == null) running.kill("SIGKILL");
      if (firstChildPid > 0) {
        try {
          process.kill(firstChildPid, "SIGKILL");
        } catch {
          // Already exited.
        }
      }
    }

    // Also verify an untrapped SIGTERM kills the child (not orphaned) and exits by signal.
    const untrapped = installed("echo $$; while :; do sleep 0.05; done");
    const proc = spawn(process.execPath, ["--require", preload, untrapped], {
      stdio: ["ignore", "pipe", "inherit"]
    });
    let childPid = 0;
    try {
      proc.stdout.setEncoding("utf8").on("data", (text: string) => {
        const parsed = Number.parseInt(text.trim(), 10);
        if (parsed > 0 && childPid === 0) {
          childPid = parsed;
          proc.kill("SIGTERM");
        }
      });
      const closed = await new Promise<{ code: number | null; signal: NodeJS.Signals | null }>((resolve) => {
        proc.on("close", (code, signal) => resolve({ code, signal }));
      });
      expect(closed).toEqual({ code: null, signal: "SIGTERM" });
      expect(childPid).toBeGreaterThan(0);
      expect(() => process.kill(childPid, 0)).toThrow();
    } finally {
      if (proc.exitCode == null && proc.signalCode == null) proc.kill("SIGKILL");
      if (childPid > 0) {
        try {
          process.kill(childPid, "SIGKILL");
        } catch {
          // Already exited.
        }
      }
    }
  });

  it("reports execve failures cleanly instead of an uncaught stack trace", () => {
    const command = installed("exit 0");
    const preload = join(mkdtempSync(join(tmpdir(), "ferricstore2-execve-err-")), "throw-execve.cjs");
    writeFileSync(preload, 'process.execve = () => { throw new Error("EPERM simulated"); };\n');
    const thrown = spawnSync(process.execPath, ["--require", preload, command], { encoding: "utf8" });
    expect(thrown.status).toBe(1);
    expect(thrown.stderr).toContain("Could not run ferricstore2");
    expect(thrown.stderr).toContain("EPERM simulated");
    expect(thrown.stderr).not.toContain("node:internal");

    const binary = join(
      command, "..", "..", `ferricstore2-${process.platform}-${process.arch}`, "bin", "ferricstore2"
    );
    chmodSync(binary, 0o644);
    const ran = spawnSync(command, { encoding: "utf8" });
    expect(ran.status).toBe(1);
    expect(ran.stderr).toContain("Could not run ferricstore2");
    expect(ran.stderr).not.toContain("node:internal");
  });

  it("runs the node in its own place, so a signal reaches the node", async () => {
    const command = installed("trap 'echo stopped; exit 0' TERM; echo $$; while :; do sleep 0.05; done");
    const running = spawn(command, { stdio: ["ignore", "pipe", "inherit"] });
    let told = "";
    running.stdout.setEncoding("utf8").on("data", (text: string) => {
      told += text;
      if (told === `${running.pid}\n`) running.kill("SIGTERM");
      else if (!told.includes("stopped")) running.kill("SIGKILL");
    });
    const status = await new Promise((resolve) => running.on("close", resolve));
    expect({ status, told }).toEqual({ status: 0, told: `${running.pid}\nstopped\n` });
  });

  it("says which platforms have a binary where npm installed none", () => {
    const command = installed("exit 0", [`ferricstore2-${process.platform}-${process.arch}`]);
    const ran = spawnSync(command, { encoding: "utf8" });
    expect(ran.status).toBe(1);
    expect(ran.stderr).toContain(`no ferricstore2 binary for ${process.platform}-${process.arch}`);
    expect(ran.stderr).toContain("darwin-arm64, darwin-x64, linux-arm64, linux-x64");
  });

  it("refuses a version that is not X.Y.Z", () => {
    expect(() => buildPackages("v0.1.0", "/nowhere", "/nowhere")).toThrow(/X\.Y\.Z/);
  });
});

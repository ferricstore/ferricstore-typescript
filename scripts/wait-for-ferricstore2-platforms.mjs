#!/usr/bin/env node
// Waits until npm lists a version for every ferricstore2 platform package, so
// @ferricstore/ferricstore2, which depends on them, is published only once an
// install can resolve them. npm serves a just-published version late, and
// for a few minutes an install of @ferricstore/ferricstore2 could otherwise
// skip the platform package without an error, leaving no binary.
//
// npm keeps two listings of a package: the abbreviated one most installers
// read (Accept: application/vnd.npm.install-v1+json) and the full one (npm 11
// reads it). Both must list the version.
//
// Usage: node scripts/wait-for-ferricstore2-platforms.mjs <version>
// FERRICSTORE2_REGISTRY, FERRICSTORE2_WAIT_INTERVAL_MS and
// FERRICSTORE2_WAIT_TIMEOUT_MS override the registry, the 15 s between checks
// and the 20 min deadline. Exits 1, naming what npm does not list, at the
// deadline.
import { setTimeout as sleepFor } from "node:timers/promises";
import { pathToFileURL } from "node:url";

import { PLATFORMS } from "./build-ferricstore2-packages.mjs";

export const DEFAULT_REGISTRY = "https://registry.npmjs.org";
export const INTERVAL_MS = 15_000;
export const TIMEOUT_MS = 20 * 60_000;
export const LISTINGS = [
  { kind: "abbreviated", accept: "application/vnd.npm.install-v1+json" },
  { kind: "full", accept: "application/json" }
];

export async function waitForPlatforms(version, options = {}) {
  const {
    fetch = globalThis.fetch,
    sleep = sleepFor,
    now = Date.now,
    log = console.log,
    registry = DEFAULT_REGISTRY,
    intervalMs = INTERVAL_MS,
    timeoutMs = TIMEOUT_MS
  } = options;
  if (!/^\d+\.\d+\.\d+$/u.test(version)) throw new Error(`version must be X.Y.Z, not ${version}`);
  let missing = PLATFORMS.flatMap(({ platform }) =>
    LISTINGS.map((listing) => ({ name: `@ferricstore/ferricstore2-${platform}`, ...listing }))
  );
  const deadline = now() + timeoutMs;
  for (;;) {
    const listed = await Promise.all(missing.map((entry) => lists(fetch, registry, entry, version)));
    missing = missing.filter((_, index) => !listed[index]);
    if (missing.length === 0) {
      log(`npm lists ${version} for every ferricstore2 platform package.`);
      return;
    }
    const left = deadline - now();
    if (left <= 0) {
      throw new Error(`npm still does not list ${version} for ${describe(missing)} after ${timeoutMs / 1000} s.`);
    }
    const wait = Math.min(intervalMs, left);
    log(`npm does not list ${version} yet for ${describe(missing)}; checking again in ${wait / 1000} s.`);
    await sleep(wait);
  }
}

/** Whether one listing has the version; an error or another status counts as not yet. */
async function lists(fetch, registry, { name, accept }, version) {
  try {
    const response = await fetch(`${registry}/${name.replaceAll("/", "%2f")}`, { headers: { accept } });
    if (!response.ok) return false;
    const body = await response.json();
    return body?.versions?.[version] != null;
  } catch {
    return false;
  }
}

/** "@ferricstore/ferricstore2-darwin-x64 (abbreviated, full)", one entry a package. */
function describe(missing) {
  const kinds = new Map();
  for (const { name, kind } of missing) kinds.set(name, [...(kinds.get(name) ?? []), kind]);
  return [...kinds].map(([name, names]) => `${name} (${names.join(", ")})`).join(", ");
}

function envNumber(name, fallback) {
  const raw = process.env[name];
  if (raw == null || raw === "") return fallback;
  const value = Number(raw);
  if (!Number.isFinite(value) || value <= 0) throw new Error(`${name} must be a positive number, not ${raw}`);
  return value;
}

if (process.argv[1] != null && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const [version] = process.argv.slice(2);
  if (version == null) {
    console.error("usage: wait-for-ferricstore2-platforms.mjs <version>");
    process.exit(2);
  }
  try {
    await waitForPlatforms(version, {
      registry: process.env.FERRICSTORE2_REGISTRY || DEFAULT_REGISTRY,
      intervalMs: envNumber("FERRICSTORE2_WAIT_INTERVAL_MS", INTERVAL_MS),
      timeoutMs: envNumber("FERRICSTORE2_WAIT_TIMEOUT_MS", TIMEOUT_MS)
    });
  } catch (error) {
    console.error(`::error::${error instanceof Error ? error.message : String(error)}`);
    process.exit(1);
  }
}

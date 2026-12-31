import { execFileSync, spawn } from "node:child_process";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  ArchiveError,
  FerricStoreClient,
  FlowAlreadyExistsError,
  FlowNotFoundError,
  JsonCodec
} from "../../src/index.js";
import { eventually, suffix } from "./live-support.js";

const ARCHIVE_URL = process.env.FERRICSTORE_ARCHIVE_URL;
const BINARY = process.env.FERRICSTORE_BINARY;
const RUN_S3_TESTS = Boolean(ARCHIVE_URL && BINARY);

interface RunningArchiveNode {
  readonly caPem: Buffer;
  readonly nativePort: number;
  readonly httpPort: number;
  readonly stop: () => Promise<void>;
}

async function startArchiveNode(prefix: string): Promise<RunningArchiveNode> {
  const workDir = await mkdtemp(join(tmpdir(), "ferricstore-ts-s3-archive-"));
  const dataDir = join(workDir, "data");
  const caKey = join(workDir, "ca.key");
  const caPemPath = join(workDir, "ca.pem");
  const serverKey = join(workDir, "server.key");
  const serverCsr = join(workDir, "server.csr");
  const serverPem = join(workDir, "server.pem");
  const extPath = join(workDir, "ext.cnf");

  execFileSync("openssl", ["req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1", "-subj", "/CN=Test CA", "-keyout", caKey, "-out", caPemPath], { stdio: "ignore" });
  execFileSync("openssl", ["req", "-newkey", "rsa:2048", "-nodes", "-subj", "/CN=localhost", "-keyout", serverKey, "-out", serverCsr], { stdio: "ignore" });
  await writeFile(extPath, "subjectAltName=DNS:localhost,IP:127.0.0.1\nextendedKeyUsage=serverAuth\n");
  execFileSync("openssl", ["x509", "-req", "-in", serverCsr, "-CA", caPemPath, "-CAkey", caKey, "-CAcreateserial", "-days", "1", "-out", serverPem, "-extfile", extPath], { stdio: "ignore" });
  const caPem = await readFile(caPemPath);

  const baseUrl = (ARCHIVE_URL ?? "").replace(/\/+$/u, "");
  const archiveUrl = `${baseUrl}/${prefix}`;
  const classes = process.env.FERRICSTORE_ARCHIVE_CLASSES ?? "audit";
  const maxWaitMs = process.env.FERRICSTORE_ARCHIVE_MAX_WAIT_MS ?? "1000";

  const child = spawn(
    BINARY ?? "ferricstore2",
    [
      "--data-dir", dataDir,
      "--host", "127.0.0.1",
      "--port", "0",
      "--http-enabled", "true",
      "--http-bind", "127.0.0.1",
      "--http-port", "0",
      "--http-tls-enabled", "true",
      "--http-tls-cert-file", serverPem,
      "--http-tls-key-file", serverKey,
      "--archive-url", archiveUrl,
      "--archive-classes", classes,
      "--archive-max-wait-ms", maxWaitMs
    ],
    {
      env: {
        ...process.env,
        FERRICSTORE_STOP_WITH_STDIN: "true"
      },
      stdio: ["pipe", "pipe", "pipe"]
    }
  );
  child.stdin?.on("error", () => undefined);

  let logs = "";
  const appendLog = (chunk: Buffer): void => {
    logs = (logs + chunk.toString("utf8")).slice(-32 * 1024);
  };
  child.stdout?.on("data", appendLog);
  child.stderr?.on("data", appendLog);

  const exited = new Promise<number | null>((resolve) => {
    child.once("close", (code) => resolve(code));
    child.once("error", () => resolve(null));
  });

  const stop = async (): Promise<void> => {
    try {
      if (child.exitCode == null && child.signalCode == null) {
        child.stdin?.end();
        const done = await Promise.race([
          exited.then(() => true),
          new Promise<boolean>((resolve) => setTimeout(() => resolve(false), 3_000))
        ]);
        if (!done) {
          child.kill("SIGTERM");
          await Promise.race([exited, new Promise((resolve) => setTimeout(resolve, 3_000))]);
        }
      }
    } finally {
      await rm(workDir, { force: true, recursive: true });
    }
  };

  try {
    const ports = await new Promise<{ readonly nativePort: number; readonly httpPort: number }>((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error(`ferricstore2 archive node did not start:\n${logs}`)), 20_000);
      const check = (): void => {
        const match = /READY port=(\d+).*http_port=(\d+)/u.exec(logs);
        if (match?.[1] != null && match[2] != null) {
          clearTimeout(timer);
          child.stdout?.off("data", check);
          resolve({ httpPort: Number(match[2]), nativePort: Number(match[1]) });
        }
      };
      child.stdout?.on("data", check);
      void exited.then((code) => {
        clearTimeout(timer);
        reject(new Error(`ferricstore2 archive node exited (${String(code)}):\n${logs}`));
      });
    });
    return { caPem, httpPort: ports.httpPort, nativePort: ports.nativePort, stop };
  } catch (error) {
    await stop();
    throw error;
  }
}

describe.skipIf(!RUN_S3_TESTS)("ferricstore2 v0.2.18 S3 Flow archive live integration (ADR-068)", () => {
  let node: RunningArchiveNode;
  let nativeClient: FerricStoreClient;
  let httpClient: FerricStoreClient;

  beforeAll(async () => {
    node = await startArchiveNode(`ts-sdk-${suffix()}`);
    nativeClient = await FerricStoreClient.fromUrl(`ferric://127.0.0.1:${node.nativePort}`, {
      codec: new JsonCodec(),
      reconnect: false
    });
    await nativeClient.aclSetUser("archive-http", ["on", ">archive-secret", "+@all", "~*"]);
    httpClient = await FerricStoreClient.fromUrl(`https://127.0.0.1:${node.httpPort}`, {
      codec: new JsonCodec(),
      httpOptions: {
        password: "archive-secret",
        tlsOptions: { ca: node.caPem },
        username: "archive-http"
      },
      reconnect: false
    });
    await eventually(
      async () => await httpClient.archiveStatus(),
      (status) => status.configured,
      "HTTP archive endpoint did not become ready",
      { intervalMs: 100, timeoutMs: 10_000 }
    );
  }, 30_000);

  afterAll(async () => {
    await nativeClient?.close();
    await httpClient?.close();
    await node?.stop();
  });

  it("archives finished Flows to S3, reads/lists/restores/erases via native TCP and HTTP, and clears policy archive", async () => {
    const type = `invoice-${suffix()}`;
    const partitionKey = `acme-${suffix()}`;

    // 1. Archive status shows configured: true and class "audit".
    const initialStatus = await nativeClient.archiveStatus();
    expect(initialStatus.configured).toBe(true);
    expect(initialStatus.lastError).toBeNull();
    expect(initialStatus.classes.some((c) => c.class === "audit" && c.archiveClass === "audit")).toBe(true);

    // 2. Policy set with valid archive class and refusal of unknown class.
    const installed = await nativeClient.installPolicy(type, { archive: "audit", retentionTtlMs: 1 });
    expect(installed.archive).toBe("audit");
    const fetchedPolicy = await nativeClient.policyGet(type);
    expect(fetchedPolicy.archive).toBe("audit");

    await expect(
      nativeClient.installPolicy(type, { archive: "no-such-class" })
    ).rejects.toSatisfy((error: unknown) =>
      error instanceof ArchiveError && error.reason === "unknown_class"
    );

    // 3. Create & complete 3 Flows with JSON payload, named values, and JSON result, with retentionTtlMs: 1.
    const ids = [`${type}-1`, `${type}-2`, `${type}-3`];
    for (const [index, id] of ids.entries()) {
      await nativeClient.create(id, {
        partitionKey,
        payload: { books: index + 1, sku: `sku-${index + 1}` },
        retentionTtlMs: 1,
        state: "draft",
        type,
        values: { customer: { tier: "gold", index } }
      });
      const [claimed] = await nativeClient.claimJobs(type, {
        limit: 1,
        partitionKey,
        state: "draft",
        worker: "billing-1"
      });
      expect(claimed?.id).toBe(id);
      if (claimed == null) throw new Error("expected claimed Flow");
      await nativeClient.complete(id, {
        ...claimed,
        result: { paid: true, totalCents: (index + 1) * 1_000 }
      });
    }

    // 4. Wait until the archive uploader packs all 3 Flows into MinIO and removes them from the node.
    await eventually(
      async () => {
        const live = await nativeClient.get(ids[0] ?? "", { partitionKey });
        const status = await nativeClient.archiveStatus({ objects: true });
        const audit = status.classes.find((c) => c.class === "audit");
        return { audit, live, status };
      },
      ({ audit, live }) => live === undefined && (audit?.flows ?? 0) >= 3 && (audit?.packs ?? 0) >= 1,
      "finished Flows were not archived to S3 within timeout",
      { intervalMs: 200, timeoutMs: 20_000 }
    );

    // Confirm get() NEVER falls back to archive.
    expect(await nativeClient.get(ids[0] ?? "", { partitionKey })).toBeUndefined();

    // 5. archiveStatus({ objects: true }) reports pack + index objects.
    const statusWithObjects = await nativeClient.archiveStatus({ objects: true });
    expect(statusWithObjects.objects?.length).toBeGreaterThanOrEqual(2);

    // 6. archiveGet decodes payload, result, values with JsonCodec, returns history & archive metadata.
    const targetId = ids[0] ?? "";
    const archived = await nativeClient.archiveGet(targetId, { history: 10, partitionKey });
    expect(archived).not.toBeNull();
    expect(archived?.id).toBe(targetId);
    expect(archived?.partitionKey).toBe(partitionKey);
    expect(archived?.state).toBe("completed");
    expect(archived?.payload).toEqual({ books: 1, sku: "sku-1" });
    expect(archived?.result).toEqual({ paid: true, totalCents: 1_000 });
    expect(archived?.values).toEqual({ customer: { index: 0, tier: "gold" } });
    expect(archived?.archive.class).toBe("audit");
    expect(archived?.archive.archiveClass).toBe("audit");
    expect(archived?.archive.pack.length).toBeGreaterThan(0);
    expect(archived?.archive.unreadable).toEqual([]);
    expect((archived?.history?.length ?? 0)).toBeGreaterThanOrEqual(2);

    // archiveGet missing id returns null.
    expect(await nativeClient.archiveGet("never-existed", { partitionKey })).toBeNull();

    // archiveGet with small maxBytes omits oversized payload cleanly.
    const omitted = await nativeClient.archiveGet(targetId, { maxBytes: 4, partitionKey });
    expect(omitted).not.toBeNull();
    expect(omitted?.payloadOmitted).toBe(true);

    // 7. archiveList & iterateArchiveList paginate cleanly over BOTH native TCP and HTTP.
    const firstPage = await nativeClient.archiveList(type, { limit: 1, partitionKey });
    expect(firstPage.flows).toHaveLength(1);
    expect(firstPage.unreadable).toEqual([]);

    const iteratedNative: string[] = [];
    for await (const summary of nativeClient.iterateArchiveList(type, { limit: 1, partitionKey })) {
      iteratedNative.push(summary.id);
    }
    expect(iteratedNative.sort()).toEqual([...ids].sort());

    const iteratedHttp: string[] = [];
    for await (const summary of httpClient.iterateArchiveList(type, { limit: 2, partitionKey })) {
      iteratedHttp.push(summary.id);
    }
    expect(iteratedHttp.sort()).toEqual([...ids].sort());

    // HTTP archiveGet parity check.
    const archivedViaHttp = await httpClient.archiveGet(targetId, { history: 2, partitionKey });
    expect(archivedViaHttp?.payload).toEqual({ books: 1, sku: "sku-1" });
    expect(archivedViaHttp?.archive.class).toBe("audit");

    // 8. archiveRestore brings Flow back to the node and classifies duplicate/missing errors.
    // Note: FLOW.ARCHIVE.RESTORE returns FLOW.GET-style metadata (without inline payload) plus archive metadata.
    const restored = await nativeClient.archiveRestore(targetId, {
      partitionKey,
      retentionTtlMs: 60_000
    });
    expect(restored.id).toBe(targetId);
    expect(restored.state).toBe("completed");
    expect(restored.archive.class).toBe("audit");

    const backOnNode = await nativeClient.get(targetId, { partitionKey, payload: true, values: ["customer"] });
    expect(backOnNode?.id).toBe(targetId);
    expect(backOnNode?.payload).toEqual({ books: 1, sku: "sku-1" });
    expect(backOnNode?.result).toEqual({ paid: true, totalCents: 1_000 });
    expect(backOnNode?.values).toEqual({ customer: { index: 0, tier: "gold" } });

    await expect(
      nativeClient.archiveRestore(targetId, { partitionKey })
    ).rejects.toBeInstanceOf(FlowAlreadyExistsError);
    await expect(
      nativeClient.archiveRestore("no-such-archived-flow", { partitionKey })
    ).rejects.toBeInstanceOf(FlowNotFoundError);

    // 9. archiveErase permanently erases targetId from S3 (and reports node: "finished" since restored),
    //    and a second archiveErase is idempotent with { flows: 0, packs: 0 }.
    const erased = await nativeClient.archiveErase(targetId, { partitionKey });
    expect(erased.flows).toBe(1);
    expect(erased.packs).toBeGreaterThanOrEqual(1);
    expect(erased.node).toBe("finished");

    expect(await nativeClient.archiveGet(targetId, { partitionKey })).toBeNull();

    const erasedAgain = await httpClient.archiveErase(targetId, { partitionKey });
    expect(erasedAgain.flows).toBe(0);
    expect(erasedAgain.packs).toBe(0);
    expect(erasedAgain.node).toBe("finished");

    // Other Flows in the same pack MUST still be intact and readable!
    const sibling = await nativeClient.archiveGet(ids[1] ?? "", { partitionKey });
    expect(sibling?.payload).toEqual({ books: 2, sku: "sku-2" });

    // 10. Clear policy archive via archive: null (both native and HTTP).
    // ferricstore2 v0.2.18 omits the archive field when unset.
    const cleared = await httpClient.installPolicy(type, { archive: null });
    expect(cleared.archive).toBeUndefined();
    const policyAfterClear = await nativeClient.policyGet(type);
    expect(policyAfterClear.archive).toBeUndefined();
  }, 45_000);
});

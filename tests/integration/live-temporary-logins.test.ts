import { spawn, type ChildProcess } from "node:child_process";
import { mkdtemp, rm } from "node:fs/promises";
import net from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { inspect } from "node:util";
import { describe, expect, it } from "vitest";
import {
  FerricStoreClient,
  JsonCodec,
  NativeAdapter,
  QueueClient,
  TemporaryLogin,
  WorkflowClient,
  complete,
  embeddedBinaryPath,
  waitForChildren,
  type LoginExpiringEvent
} from "../../src/index.js";
import {
  eventually,
  httpIntegration,
  integrationClient,
  suffix,
  url
} from "./live-support.js";

function authUrlFor(username: string, password: string): string {
  const base = new URL(url());
  base.username = encodeURIComponent(username);
  base.password = encodeURIComponent(password);
  return base.toString();
}

async function loginClient(username: string, password: string): Promise<FerricStoreClient> {
  if (!httpIntegration()) {
    return await FerricStoreClient.fromUrl(authUrlFor(username, password), {
      codec: new JsonCodec(),
      reconnect: { baseDelayMs: 25, maxDelayMs: 100, maxRetries: 5 }
    });
  }
  const { readFileSync } = await import("node:fs");
  const caFile = process.env.FERRICSTORE_CA_FILE;
  return await FerricStoreClient.fromUrl(url(), {
    codec: new JsonCodec(),
    httpOptions: {
      http2: process.env.FERRICSTORE_HTTP2 === "true",
      password,
      tlsOptions: caFile == null || caFile === "" ? {} : { ca: readFileSync(caFile) },
      username
    },
    reconnect: false
  });
}

async function freePort(): Promise<number> {
  return await new Promise<number>((resolve, reject) => {
    const server = net.createServer();
    server.once("error", reject);
    server.listen(0, "127.0.0.1", () => {
      const address = server.address();
      if (address == null || typeof address === "string") {
        server.close(() => reject(new Error("could not allocate TCP port")));
        return;
      }
      const { port } = address;
      server.close((error) => {
        if (error != null) reject(error);
        else resolve(port);
      });
    });
  });
}

interface ClusterNodeHandle {
  readonly id: number;
  readonly port: number;
  readonly proc: ChildProcess;
  stop(): Promise<void>;
}

async function startThreeNodeCluster(binary: string): Promise<{
  readonly nodes: readonly ClusterNodeHandle[];
  readonly stop: () => Promise<void>;
}> {
  const root = await mkdtemp(join(tmpdir(), "ferricstore-ts-temp-login-cluster-"));
  const nativePorts = await Promise.all([freePort(), freePort(), freePort()]);
  const peerPorts = await Promise.all([freePort(), freePort(), freePort()]);
  const clusterNodes = [0, 1, 2].map((i) => `127.0.0.1:${nativePorts[i]}:${peerPorts[i]}`).join(",");
  const nodes: ClusterNodeHandle[] = [];

  try {
    for (let i = 0; i < 3; i += 1) {
      const id = i + 1;
      const port = nativePorts[i];
      const peerPort = peerPorts[i];
      if (port == null || peerPort == null) throw new Error("missing allocated cluster port");
      const dataDir = join(root, `n${id}`);
      const proc = spawn(
        binary,
        [
          "--data-dir", dataDir,
          "--host", "127.0.0.1",
          "--port", String(port),
          "--peer-port", String(peerPort),
          "--shards", "4",
          "--discovery", "static",
          "--cluster-nodes", clusterNodes,
          "--node-id", String(id)
        ],
        {
          env: { ...process.env, FERRICSTORE_STOP_WITH_STDIN: "true" },
          stdio: ["pipe", "pipe", "pipe"]
        }
      );
      proc.stdin?.on("error", () => undefined);
      const exited = new Promise<void>((resolve) => {
        proc.once("close", () => resolve());
        proc.once("error", () => resolve());
      });
      nodes.push({
        id,
        port,
        proc,
        stop: async () => {
          if (proc.exitCode == null && proc.signalCode == null) {
            proc.stdin?.end();
            const closed = await Promise.race([
              exited.then(() => true),
              new Promise<boolean>((resolve) => setTimeout(() => resolve(false), 1_500))
            ]);
            if (!closed) {
              proc.kill("SIGKILL");
              await exited;
            }
          } else {
            await exited;
          }
        }
      });
    }

    await eventually(
      async () => {
        let readyCount = 0;
        for (const node of nodes) {
          const probe = await FerricStoreClient.fromUrl(`ferric://127.0.0.1:${node.port}`, {
            nativeOptions: { connectTimeoutMs: 1_000, timeoutMs: 2_000 },
            reconnect: false
          });
          try {
            await probe.ping();
            readyCount += 1;
          } finally {
            await probe.close();
          }
        }
        return readyCount;
      },
      (count) => count === 3,
      "3-node ferricstore2 cluster did not become reachable",
      { intervalMs: 150, timeoutMs: 30_000 }
    );

    return {
      nodes,
      stop: async () => {
        await Promise.all(nodes.map(async (node) => await node.stop()));
        await rm(root, { force: true, recursive: true });
      }
    };
  } catch (error) {
    await Promise.all(nodes.map(async (node) => await node.stop()));
    await rm(root, { force: true, recursive: true });
    throw error;
  }
}

describe("FerricStore temporary logins integration", () => {
  it("supports issue, redaction, scoped queue/workflow/push work, list, renew, and revoke", async () => {
    const runId = suffix();
    const admin = await integrationClient({ codec: new JsonCodec() });
    const scalerName = `scaler-${runId.slice(0, 8)}`;
    const scalerPassword = `scale-${runId}`;
    const mailType = `mail-${runId.slice(0, 8)}`;
    const partType = `part-${runId.slice(0, 8)}`;
    const tripType = `trip-${runId.slice(0, 8)}`;
    const deniedType = `pay-${runId.slice(0, 8)}`;
    const tenantPrefix = `acme-${runId.slice(0, 8)}`;
    const otherPrefix = `other-${runId.slice(0, 8)}`;

    let scaler: FerricStoreClient | undefined;
    let workerClient: FerricStoreClient | undefined;
    let noMaxLogin: TemporaryLogin | undefined;
    try {
      await admin.aclSetUser(scalerName, [
        "reset", "on", `>${scalerPassword}`,
        `~${tenantPrefix}:*`, "+@worker", "+acl|issue"
      ]);
      scaler = await eventually(
        async () => await loginClient(scalerName, scalerPassword),
        () => true,
        "scaler client did not authenticate",
        { intervalMs: 50, timeoutMs: 5_000 }
      );

      const login = await scaler.issueTemporaryLogin({
        maxSeconds: 1_800,
        name: "mailer",
        rules: [`~${tenantPrefix}:*`, "+@worker"],
        ttlSeconds: 600,
        types: [mailType, partType, tripType]
      });
      expect(login).toBeInstanceOf(TemporaryLogin);
      expect(login.username.startsWith("mailer.")).toBe(true);
      expect(login.password.length).toBeGreaterThan(10);
      expect(login.canSelfRenew).toBe(true);
      expect(login.maxExpiresAtMs).not.toBeNull();
      expect(String(login)).not.toContain(login.password);
      expect(JSON.stringify(login)).not.toContain(login.password);
      expect(inspect(login)).not.toContain(login.password);

      noMaxLogin = await scaler.issueTemporaryLogin({
        rules: [`~${tenantPrefix}:*`, "+@worker"],
        ttlSeconds: 120,
        types: [mailType]
      });
      expect(noMaxLogin.canSelfRenew).toBe(false);
      expect(noMaxLogin.maxExpiresAtMs).toBeNull();

      const ownIssued = await scaler.listTemporaryLogins();
      expect(ownIssued.map((row) => row.username)).toEqual(expect.arrayContaining([login.username, noMaxLogin.username]));
      const byScaler = await admin.listTemporaryLogins({ issuedBy: scalerName });
      expect(byScaler.map((row) => row.username)).toEqual(expect.arrayContaining([login.username, noMaxLogin.username]));
      const allIssued = await admin.listTemporaryLogins({ all: true });
      expect(allIssued.some((row) => row.username === login.username && row.issuer === scalerName)).toBe(true);

      workerClient = await loginClient(login.username, login.password);

      // Seed allowed and disallowed flows.
      for (let i = 0; i < 3; i += 1) {
        await admin.create(`m-${runId}-${i}`, { partitionKey: `${tenantPrefix}:1`, payload: `p${i}`, type: mailType });
      }
      await admin.create(`pay-${runId}`, { partitionKey: `${tenantPrefix}:1`, payload: "secret", type: deniedType });
      await admin.create(`other-${runId}`, { partitionKey: `${otherPrefix}:1`, payload: "secret", type: mailType });

      // Queue worker works under temporary login.
      const qResult = await new QueueClient(workerClient)
        .queue(mailType)
        .worker({ batchSize: 10, concurrency: 3, partitionKey: `${tenantPrefix}:1` })
        .runOnce(async () => "done");
      expect(qResult.claimed).toBe(3);
      expect(qResult.completed).toBe(3);

      // Native push subscription works under temporary login.
      if (!httpIntegration()) {
        const pushConn = await NativeAdapter.fromUrl(authUrlFor(login.username, login.password));
        try {
          await admin.create(`push-${runId}`, { partitionKey: `${tenantPrefix}:1`, payload: "by-push", type: mailType });
          const sub = await pushConn.openFlowPushSubscription({
            claimCommand: [
              "FLOW.CLAIM_DUE", mailType, "STATE", "queued", "WORKER", "push-w",
              "LEASE_MS", 30_000, "LIMIT", 10, "PARTITION", `${tenantPrefix}:1`, "RETURN", "JOBS_COMPACT"
            ],
            initialCredits: 2,
            maxBatch: 1
          });
          try {
            const batch = await sub.next(5_000) as [Buffer, Buffer, Buffer, number | bigint][] | undefined;
            expect(batch).toHaveLength(1);
            const first = batch?.[0];
            expect(first).toBeDefined();
            if (first != null) {
              await workerClient.complete(String(first[0]), {
                fencingToken: first[3],
                leaseToken: first[2],
                partitionKey: String(first[1])
              });
            }
          } finally {
            await sub.close();
          }
        } finally {
          await pushConn.close();
        }
      }

      // Workflow with children works under temporary login.
      const flows = new WorkflowClient(workerClient);
      const part = flows.workflow({ initialState: "queued", type: partType });
      const trip = flows.workflow({ initialState: "split", type: tripType });
      part.state("queued", async (ctx) => complete({ result: `${String(ctx.payload)}!` }));
      trip.state("split", async () => waitForChildren(
        ["a", "b"].map((item) => ({ id: `c-${runId}-${item}`, payload: item, type: partType })),
        { failure: "sad", success: "join", waitState: "waiting" }
      ));
      let joined = "";
      trip.state("join", async (ctx) => {
        const group = await ctx.flow.childResults<string>();
        joined = (group?.children ?? []).map((child) => child.result).join("");
        return complete({ result: joined });
      });
      await admin.create(`trip-${runId}`, { partitionKey: `${tenantPrefix}:2`, state: "split", type: tripType });
      const tripWorker = trip.worker({ partitionKey: `${tenantPrefix}:2`, states: ["split", "join"] });
      const partWorker = part.worker({ partitionKey: `${tenantPrefix}:2`, states: ["queued"] });
      for (const turn of [tripWorker, partWorker, partWorker, tripWorker]) {
        await turn.runOnce();
      }
      expect(joined).toBe("a!b!");

      // Disallowed type and disallowed partition are refused with NOPERM.
      await expect(workerClient.get(`pay-${runId}`, { partitionKey: `${tenantPrefix}:1` })).rejects.toThrow(/NOPERM/u);
      await expect(workerClient.get(`other-${runId}`, { partitionKey: `${otherPrefix}:1` })).rejects.toThrow(/NOPERM/u);

      // Renew extends expiry and keeps working.
      const renewed = await scaler.renewTemporaryLogin(login.username, 900);
      expect(renewed.username).toBe(login.username);
      expect(renewed.expiresAtMs).toBeGreaterThanOrEqual(login.expiresAtMs);
      expect((await workerClient.get(`m-${runId}-0`, { partitionKey: `${tenantPrefix}:1` }))?.state).toBe("completed");

      // Revoke individual + revoke ALL BY issuer.
      await expect(scaler.revokeTemporaryLogins({ usernames: [login.username] })).resolves.toBe(1);
      await eventually(
        async () => {
          try {
            await workerClient?.get(`m-${runId}-0`, { partitionKey: `${tenantPrefix}:1` });
            return false;
          } catch {
            return true;
          }
        },
        (rejected) => rejected,
        "revoked temporary login was still accepted",
        { intervalMs: 50, timeoutMs: 5_000 }
      );

      await expect(admin.revokeTemporaryLogins({ all: true, issuedBy: scalerName })).resolves.toBe(1);
      await expect(admin.listTemporaryLogins({ issuedBy: scalerName })).resolves.toEqual([]);
    } finally {
      await workerClient?.close().catch(() => undefined);
      await scaler?.close().catch(() => undefined);
      await admin.revokeTemporaryLogins({ all: true, issuedBy: scalerName }).catch(() => undefined);
      await admin.aclDelUser(scalerName).catch(() => undefined);
      await admin.close();
    }
  }, 60_000);

  it("auto-renews a QueueWorker past initial TTL and gracefully drains in-flight work at MAX", async () => {
    const runId = suffix();
    const admin = await integrationClient({ codec: new JsonCodec() });
    const queueType = `autorenew-q-${runId.slice(0, 8)}`;
    const partition = `renew-${runId.slice(0, 8)}:1`;

    let workerClient: FerricStoreClient | undefined;
    try {
      const login = await admin.issueTemporaryLogin({
        maxSeconds: 6,
        name: "qrenew",
        rules: [`~${partition}`, "+@worker"],
        ttlSeconds: 2,
        types: [queueType]
      });

      workerClient = await loginClient(login.username, login.password);
      const processed: string[] = [];
      const events: LoginExpiringEvent[] = [];

      const worker = new QueueClient(workerClient).queue(queueType).worker({
        concurrency: 2,
        idleSleepMs: 50,
        maxIdleSleepMs: 100,
        onLoginExpiring: (event) => {
          events.push(event);
        },
        partitionKey: partition
      });

      const runPromise = worker.run(async (job) => {
        if (job.id.endsWith("-slow")) {
          // Hold this job briefly across the MAX boundary to prove graceful drain finishes it cleanly.
          await new Promise((resolve) => setTimeout(resolve, 600));
        }
        processed.push(job.id);
        return "ok";
      });

      // Job 1 right away.
      await admin.create(`j-${runId}-1`, { partitionKey: partition, payload: 1, type: queueType });
      await eventually(
        async () => processed.includes(`j-${runId}-1`),
        Boolean,
        "initial job did not complete",
        { intervalMs: 50, timeoutMs: 5_000 }
      );

      // Wait PAST the initial 2s TTL (2.6s) — worker MUST still be alive via automatic zero-config self-renewal!
      await new Promise((resolve) => setTimeout(resolve, 2_600));
      await admin.create(`j-${runId}-past-ttl`, { partitionKey: partition, payload: 2, type: queueType });
      await eventually(
        async () => processed.includes(`j-${runId}-past-ttl`),
        Boolean,
        "post-TTL job did not complete via automatic self-renewal",
        { intervalMs: 50, timeoutMs: 5_000 }
      );

      // Enqueue a slightly slower job as MAX approaches so graceful drain lets it finish cleanly.
      await admin.create(`j-${runId}-slow`, { partitionKey: partition, payload: 3, type: queueType });

      // Worker run() MUST exit cleanly when maxExpiresAtMs is reached (well before 15s)!
      await runPromise;

      expect(processed).toContain(`j-${runId}-1`);
      expect(processed).toContain(`j-${runId}-past-ttl`);
      expect(events).toHaveLength(1);
      expect(events[0]?.username).toBe(login.username);
      expect(events[0]?.reason).toBe("max_lifetime_reached");
      expect(events[0]?.maxExpiresAtMs).toBe(login.maxExpiresAtMs);
      expect(JSON.stringify(events[0])).not.toContain(login.password);

      // If the slow job was claimed before MAX, it MUST have completed cleanly rather than failing mid-flight.
      const slowRecord = await admin.get(`j-${runId}-slow`, { partitionKey: partition });
      if (processed.includes(`j-${runId}-slow`)) {
        expect(slowRecord?.state).toBe("completed");
      }
    } finally {
      await workerClient?.close().catch(() => undefined);
      await admin.close();
    }
  }, 30_000);

  it("auto-renews a WorkflowWorker past initial TTL and gracefully drains at MAX", async () => {
    const runId = suffix();
    const admin = await integrationClient({ codec: new JsonCodec() });
    const wfType = `autorenew-wf-${runId.slice(0, 8)}`;
    const partition = `wfrenew-${runId.slice(0, 8)}:1`;

    let workerClient: FerricStoreClient | undefined;
    try {
      const login = await admin.issueTemporaryLogin({
        maxSeconds: 5,
        name: "wfrenew",
        rules: [`~${partition}`, "+@worker"],
        ttlSeconds: 2,
        types: [wfType]
      });

      workerClient = await loginClient(login.username, login.password);
      const completedIds: string[] = [];
      const events: LoginExpiringEvent[] = [];

      const wf = new WorkflowClient(workerClient).workflow({ initialState: "queued", type: wfType });
      wf.state("queued", async (ctx) => {
        completedIds.push(ctx.id);
        return complete({ result: "done" });
      });

      const runPromise = wf.worker({
        idleSleepMs: 50,
        maxIdleSleepMs: 100,
        onLoginExpiring: (event) => {
          events.push(event);
        },
        partitionKey: partition
      }).run();

      await admin.create(`wf-${runId}-1`, { partitionKey: partition, type: wfType });
      await eventually(
        async () => completedIds.includes(`wf-${runId}-1`),
        Boolean,
        "initial workflow did not complete",
        { intervalMs: 50, timeoutMs: 5_000 }
      );

      // Past initial 2s TTL -> self-renewal keeps WorkflowWorker alive!
      await new Promise((resolve) => setTimeout(resolve, 2_400));
      await admin.create(`wf-${runId}-2`, { partitionKey: partition, type: wfType });
      await eventually(
        async () => completedIds.includes(`wf-${runId}-2`),
        Boolean,
        "post-TTL workflow did not complete via self-renewal",
        { intervalMs: 50, timeoutMs: 5_000 }
      );

      await runPromise;

      expect(events).toHaveLength(1);
      expect(events[0]?.reason).toBe("max_lifetime_reached");
      expect(events[0]?.username).toBe(login.username);
    } finally {
      await workerClient?.close().catch(() => undefined);
      await admin.close();
    }
  }, 30_000);

  it.skipIf(httpIntegration())("auto-renews a FlowPushSubscription past initial TTL and stops cleanly at MAX", async () => {
    const runId = suffix();
    const admin = await integrationClient({ codec: new JsonCodec() });
    const pushType = `autorenew-push-${runId.slice(0, 8)}`;
    const partition = `pushrenew-${runId.slice(0, 8)}:1`;

    let pushConn: NativeAdapter | undefined;
    try {
      const login = await admin.issueTemporaryLogin({
        maxSeconds: 5,
        name: "pushrenew",
        rules: [`~${partition}`, "+@worker"],
        ttlSeconds: 2,
        types: [pushType]
      });

      pushConn = await NativeAdapter.fromUrl(authUrlFor(login.username, login.password));
      const events: LoginExpiringEvent[] = [];
      const sub = await pushConn.openFlowPushSubscription({
        claimCommand: [
          "FLOW.CLAIM_DUE", pushType, "STATE", "queued", "WORKER", "push-auto",
          "LEASE_MS", 30_000, "LIMIT", 10, "PARTITION", partition, "RETURN", "JOBS_COMPACT"
        ],
        initialCredits: 10,
        maxBatch: 5,
        onLoginExpiring: (event) => {
          events.push(event);
        }
      });

      const received: string[] = [];
      const consumer = (async () => {
        for await (const batch of sub) {
          for (const item of batch as [Buffer, Buffer, Buffer, number | bigint][]) {
            received.push(String(item[0]));
            await pushConn?.executeCommandArgs([
              "FLOW.COMPLETE", String(item[0]), item[2], "FENCING", item[3], "PARTITION", String(item[1])
            ]);
          }
          if (!sub.closed) {
            await sub.grantCredits(batch.length).catch(() => undefined);
          }
        }
      })();

      await admin.create(`p-${runId}-1`, { partitionKey: partition, type: pushType });
      await eventually(
        async () => received.includes(`p-${runId}-1`),
        Boolean,
        "initial pushed job was not received",
        { intervalMs: 50, timeoutMs: 5_000 }
      );

      // Wait past initial 2s TTL -> push subscription MUST stay alive via automatic self-renewal!
      await new Promise((resolve) => setTimeout(resolve, 2_400));
      await admin.create(`p-${runId}-2`, { partitionKey: partition, type: pushType });
      await eventually(
        async () => received.includes(`p-${runId}-2`),
        Boolean,
        "post-TTL pushed job was not received",
        { intervalMs: 50, timeoutMs: 5_000 }
      );

      // Consumer loop ends cleanly when keeper closes subscription at MAX!
      await consumer;
      expect(events).toHaveLength(1);
      expect(events[0]?.reason).toBe("max_lifetime_reached");
    } finally {
      await pushConn?.close().catch(() => undefined);
      await admin.close();
    }
  }, 30_000);

  it("drains cleanly with revoked_or_expired when a temporary login is revoked while a worker is running", async () => {
    const runId = suffix();
    const admin = await integrationClient({ codec: new JsonCodec() });
    const queueType = `revoked-q-${runId.slice(0, 8)}`;
    const partition = `revoked-${runId.slice(0, 8)}:1`;

    let workerClient: FerricStoreClient | undefined;
    try {
      const login = await admin.issueTemporaryLogin({
        maxSeconds: 60,
        name: "revokeworker",
        rules: [`~${partition}`, "+@worker"],
        ttlSeconds: 30,
        types: [queueType]
      });

      workerClient = await loginClient(login.username, login.password);
      const processed: string[] = [];
      const events: LoginExpiringEvent[] = [];

      const worker = new QueueClient(workerClient).queue(queueType).worker({
        idleSleepMs: 50,
        maxIdleSleepMs: 100,
        onLoginExpiring: (event) => {
          events.push(event);
        },
        partitionKey: partition
      });

      const runPromise = worker.run(async (job) => {
        processed.push(job.id);
        return "ok";
      });

      await admin.create(`r-${runId}-1`, { partitionKey: partition, type: queueType });
      await eventually(
        async () => processed.includes(`r-${runId}-1`),
        Boolean,
        "worker did not process job before revocation",
        { intervalMs: 50, timeoutMs: 5_000 }
      );

      // Revoke while running -> worker MUST drain and exit cleanly with reason "revoked_or_expired".
      await expect(admin.revokeTemporaryLogins({ usernames: [login.username] })).resolves.toBe(1);
      await runPromise;

      expect(events).toHaveLength(1);
      expect(events[0]?.username).toBe(login.username);
      expect(events[0]?.reason).toBe("revoked_or_expired");
    } finally {
      await workerClient?.close().catch(() => undefined);
      await admin.close();
    }
  }, 30_000);

  it.skipIf(httpIntegration())("accepts ACL ISSUE, RENEW, ISSUED, and REVOKE through a follower in a 3-node cluster", async () => {
    const binary = embeddedBinaryPath();
    const cluster = await startThreeNodeCluster(binary);
    const clients: FerricStoreClient[] = [];
    try {
      // Wait for Raft leadership to settle and configure admin/scaler users.
      let leaderIndex = -1;
      await eventually(
        async () => {
          for (let i = 0; i < cluster.nodes.length; i += 1) {
            const node = cluster.nodes[i];
            if (node == null) continue;
            const c = await FerricStoreClient.fromUrl(`ferric://127.0.0.1:${node.port}`, {
              nativeOptions: { timeoutMs: 2_000 },
              reconnect: false
            });
            try {
              await c.aclSetUser("default", ["on", ">cluster-admin", "~*", "+@all"]);
              leaderIndex = i;
              return true;
            } catch {
              // Not yet leader or not ready.
            } finally {
              await c.close();
            }
          }
          return false;
        },
        Boolean,
        "3-node cluster did not accept initial ACL bootstrap",
        { intervalMs: 200, timeoutMs: 30_000 }
      );

      const leaderNode = cluster.nodes[leaderIndex];
      const followerNode = cluster.nodes[(leaderIndex + 1) % cluster.nodes.length];
      const otherFollower = cluster.nodes[(leaderIndex + 2) % cluster.nodes.length];
      if (leaderNode == null || followerNode == null || otherFollower == null) {
        throw new Error("missing cluster node handles");
      }

      const leaderAdmin = await FerricStoreClient.fromUrl(
        `ferric://default:cluster-admin@127.0.0.1:${leaderNode.port}`,
        { codec: new JsonCodec() }
      );
      clients.push(leaderAdmin);
      // Finalize cluster format level so all 3 voters agree on temporary logins (format level 4).
      await eventually(
        async () => {
          try {
            await leaderAdmin.command("CLUSTER.UPGRADE", "FINALIZE");
            return true;
          } catch (error) {
            return error instanceof Error && /already/iu.test(error.message);
          }
        },
        Boolean,
        "3-node cluster did not finalize format upgrade",
        { intervalMs: 150, timeoutMs: 15_000 }
      );
      await leaderAdmin.aclSetUser("scaler", ["reset", "on", ">scale-pass", "~acme:*", "+@worker", "+acl|issue"]);
      await leaderAdmin.create("cluster-flow-1", { partitionKey: "acme:1", payload: { ok: true }, type: "mail" });

      // Connect scaler directly to a FOLLOWER node!
      const followerScaler = await eventually(
        async () => await FerricStoreClient.fromUrl(
          `ferric://scaler:scale-pass@127.0.0.1:${followerNode.port}`,
          { codec: new JsonCodec(), reconnect: false }
        ),
        () => true,
        "follower did not accept scaler credentials after replication",
        { intervalMs: 100, timeoutMs: 10_000 }
      );
      clients.push(followerScaler);

      // Issue, list, renew, and revoke ALL through the follower node!
      const issued = await followerScaler.issueTemporaryLogin({
        maxSeconds: 6,
        name: "follower-w",
        rules: ["~acme:*", "+@worker"],
        ttlSeconds: 2,
        types: ["mail"]
      });
      expect(issued.username.startsWith("follower-w.")).toBe(true);

      const listed = await followerScaler.listTemporaryLogins();
      expect(listed.some((entry) => entry.username === issued.username)).toBe(true);

      const renewed = await followerScaler.renewTemporaryLogin(issued.username, 3);
      expect(renewed.username).toBe(issued.username);

      // Temporary login client connects with followers FIRST in fromUrls() and runs a QueueWorker past TTL!
      const workerClusterUrls = [
        `ferric://${issued.username}:${issued.password}@127.0.0.1:${followerNode.port}`,
        `ferric://${issued.username}:${issued.password}@127.0.0.1:${otherFollower.port}`,
        `ferric://${issued.username}:${issued.password}@127.0.0.1:${leaderNode.port}`
      ];
      const clusterWorkerClient = await eventually(
        async () => await FerricStoreClient.fromUrls(workerClusterUrls, { codec: new JsonCodec() }),
        () => true,
        "cluster worker did not connect with temporary login",
        { intervalMs: 100, timeoutMs: 10_000 }
      );
      clients.push(clusterWorkerClient);

      const handled: string[] = [];
      const events: LoginExpiringEvent[] = [];
      const worker = new QueueClient(clusterWorkerClient).queue("mail").worker({
        idleSleepMs: 50,
        maxIdleSleepMs: 100,
        onLoginExpiring: (event) => {
          events.push(event);
        },
        partitionKey: "acme:1"
      });
      const runPromise = worker.run(async (job) => {
        handled.push(job.id);
        return "cluster-ok";
      });

      await eventually(
        async () => handled.includes("cluster-flow-1"),
        Boolean,
        "cluster worker did not handle initial flow",
        { intervalMs: 50, timeoutMs: 10_000 }
      );
      await runPromise;
      expect(events).toHaveLength(1);
      expect(events[0]?.reason).toBe("max_lifetime_reached");

      // Also verify revoke through follower on a fresh login.
      const second = await followerScaler.issueTemporaryLogin({
        rules: ["~acme:*", "+@worker"],
        ttlSeconds: 60,
        types: ["mail"]
      });
      await expect(followerScaler.revokeTemporaryLogins({ usernames: [second.username] })).resolves.toBe(1);
    } finally {
      await Promise.all(clients.map(async (c) => await c.close().catch(() => undefined)));
      await cluster.stop();
    }
  }, 60_000);
});

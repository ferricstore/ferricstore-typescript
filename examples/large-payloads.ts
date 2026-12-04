// Large payloads: a document of about 500 KB goes through a queue and a
// workflow as an ordinary payload. Reads return payloads inline up to 64 KiB
// and leave larger ones on the server's disk; workers and workflow handlers
// still get the whole payload, because a claim fetches the large ones by
// reference in one extra request per batch.
import { fileURLToPath } from "node:url";

import { FerricStoreClient, JsonCodec, QueueClient, WorkflowClient, complete, transition } from "../src/index.js";

export interface Document {
  readonly name: string;
  readonly body: string;
}

/** A document of `bytes` characters, well above the 64 KiB inline limit. */
export function document(name: string, bytes = 500_000): Document {
  return { name, body: "lorem ipsum ".repeat(Math.ceil(bytes / 12)).slice(0, bytes) };
}

/** Indexes documents through a queue; returns each document's word count by id. */
export async function indexDocuments(
  flow: FerricStoreClient,
  docs: ReadonlyMap<string, Document>,
  queueName = "index-documents"
): Promise<Map<string, number>> {
  const queue = new QueueClient(flow).queue(queueName);
  for (const [id, doc] of docs) {
    await queue.enqueue(id, { idempotent: true, payload: doc });
  }

  const words = new Map<string, number>();
  const worker = queue.worker({ batchSize: 10, worker: "indexer-1" });
  while (words.size < docs.size) {
    const { claimed } = await worker.runOnce(async (job) => {
      // job.payload is the whole document, even at 500 KB.
      const doc = job.payload as Document;
      const count = doc.body.split(" ").filter(Boolean).length;
      words.set(job.id, count);
      return { words: count };
    });
    if (claimed === 0) break;
  }
  return words;
}

/** Runs one document through a two-state workflow; every handler sees the whole payload. */
export async function summarizeDocument(flow: FerricStoreClient, id: string, doc: Document): Promise<unknown> {
  const summaries = new WorkflowClient(flow).workflow({ initialState: "received", type: "summarize-document" });
  summaries.state("received", async (ctx) => {
    const received = ctx.payload as Document;
    if (received.body.length !== doc.body.length) throw new Error("document arrived incomplete");
    return transition("summarized");
  });
  summaries.state("summarized", async (ctx) => {
    const { name, body } = ctx.payload as Document;
    return complete({ result: { name, bytes: body.length, preview: body.slice(0, 40) } });
  });

  await summaries.start(id, { idempotent: true, payload: doc });
  const worker = summaries.worker({ states: ["received", "summarized"], worker: "summarizer-1" });
  for (let round = 0; round < 10; round += 1) {
    await worker.runOnce();
    const record = await flow.get(id, { full: true });
    if (record?.state === "completed") return record.result;
  }
  throw new Error(`${id} did not complete`);
}

/**
 * Reads a large payload outside a worker. `get()` reports it omitted, with
 * its size and reference; `valueMGet()` reads it by that reference.
 */
export async function readLargePayload(flow: FerricStoreClient, id: string): Promise<Document | undefined> {
  const record = await flow.get(id, { payload: true });
  if (record == null) return undefined;
  if (record.payloadOmitted !== true) return record.payload as Document;
  const [payload] = await flow.valueMGet([record.payloadRef ?? ""], { maxBytes: record.payloadSize });
  return payload as Document;
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const flow = await FerricStoreClient.fromUrl(process.env.FERRICSTORE_URL ?? "ferric://127.0.0.1:6388", {
    codec: new JsonCodec()
  });
  const docs = new Map([
    ["doc-1", document("handbook.txt")],
    ["doc-2", document("notes.txt", 200_000)]
  ]);
  console.log(await indexDocuments(flow, docs));
  console.log(await summarizeDocument(flow, "doc-3", document("report.txt")));
  console.log((await readLargePayload(flow, "doc-1"))?.body.length);
  await flow.close();
}

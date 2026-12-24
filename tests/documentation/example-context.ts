// What the short examples in doc comments and guides may use without declaring it: a connected
// client, a claimed job, and the functions of an imaginary application. Nothing here is executed;
// the documentation examples test type-checks the examples against these declarations.
import type { ClaimedItem, CreateItem, FerricStoreClient, Queue, Workflow } from "../../src/index.js";
import type { InvokableLangGraph } from "../../src/langgraph.js";

export declare const client: FerricStoreClient;
/** A client connected to a cluster of FerricStore servers. */
export declare const cluster: FerricStoreClient;
export declare const oldNode: FerricStoreClient;

/** A claimed job, as a worker gets it. */
export declare const job: ClaimedItem;
/** The queue of e-mails to send. */
export declare const queue: Queue;

export declare const couponCodes: string[];
export declare const deviceIds: string[];
export declare const discontinuedSkus: string[];
export declare const existingUsernames: string[];
export declare const expiredSessionKeys: string[];
export declare const idsOfCustomer: string[];
export declare const photoNames: string[];
export declare const processedIds: string[];
export declare const showAnswers: boolean;
export declare const urls: string[];
export declare const webhook: { readonly id: string };

export declare function decrypt(bytes: Buffer): Buffer;
export declare function encrypt(bytes: Buffer): Buffer;
export declare function handleCheckout(): Promise<void>;
export declare function handleWebhook(event: { readonly id: string }): Promise<void>;
export declare function refreshExchangeRates(): Promise<void>;
export declare function renderProductPage(id: number | string): Promise<string>;
export declare function resizePhoto(name: string): Promise<void>;
export declare function sendEmail(to: string, text: string): Promise<void>;
export declare function chargeCard(idempotencyKey: string, cents: number): Promise<{ readonly id: string }>;
export declare function sendReceipt(orderId: string): Promise<void>;

/** E-mails, orders and claimed jobs that an application has at hand. */
export declare const emails: CreateItem[];
export declare const orders: CreateItem[];
export declare const doneJobs: ClaimedItem[];
export declare const remaining: ClaimedItem[];
/** A claimed film that has to be encoded. */
export declare const film: ClaimedItem;
/** The workflow of an order. */
export declare const workflow: Workflow;
/** A compiled LangGraph graph that answers a question. */
export declare const graph: InvokableLangGraph<{ question: string }, { answer: string }>;

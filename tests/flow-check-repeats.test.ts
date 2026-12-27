/**
 * What the checker says about work that a second run of a handler would do twice.
 *
 * These rules only recommend. Advice that is wrong for the place does harm all the same: a key that
 * is the same for two payments makes the second one disappear.
 */
import { describe, expect, it } from "vitest";
import { charge, checkCode, checkFiles, orders } from "./flow-check-support.js";

const KEY = "`${ctx.id}:charge`";
const STRIPE = 'import Stripe from "stripe"; const stripe = new Stripe("key");';
const PAY = "await stripe.paymentIntents.create({ amount: 1 });";
const ADVICE = ["FLOW101 recommendation charge"];

describe("FLOW101: a call that is not safe to repeat", () => {
  it.each([
    ["", 'await fetch("https://bank", { method: "POST", body: JSON.stringify({ total: ctx.payload.total }) });'],
    ["", 'await fetch("https://bank", { method: "patch" });'],
    ["", 'await globalThis.fetch("https://bank", { method: "POST" });'],
    ["", 'const options = { method: "POST" }; const answer = await fetch("https://bank", options);'],
    ["", 'await fetch("https://bank", { method: "POST", headers: { Authorization: "me" } });'],
    ["", 'await fetch("https://bank", { method: "POST", headers: new Headers({ Authorization: "me" }) });'],
    ["", 'await fetch("https://bank", { method: "POST", headers: [["Authorization", "me"]] });'],
    ["", 'const headers = new Headers(); headers.set("Accept", "json"); await fetch("https://bank", { method: "POST", headers });'],
    ['const WHO = { "User-Agent": "me" };', 'await fetch("https://bank", { method: "POST", headers: { ...WHO, Accept: "json" } });'],
    ['const who = () => ({ "User-Agent": "me" });', 'await fetch("https://bank", { method: "POST", headers: who() });'],
    ["", 'await fetch(new Request("https://bank", { method: "POST" }));'],
    ['import { fetch } from "undici";', 'await fetch("https://bank", { method: "POST" });'],
    ['import { request } from "undici";', 'await request("https://bank", { method: "POST" });'],
    ['import fetch from "node-fetch";', 'await fetch("https://bank", { method: "POST" });'],
    ['import axios from "axios";', 'await axios.post("https://bank", { total: 1 });'],
    ['import axios from "axios";', 'await axios.patch("https://bank", {}, { headers: { Authorization: "me" } });'],
    ['import axios from "axios";', 'await axios({ url: "https://bank", method: "post" });'],
    ['import axios from "axios";', 'await axios("https://bank", { method: "post" });'],
    ['import axios from "axios";', 'await axios.request({ url: "https://bank", method: "POST" });'],
    ['const axios = require("axios"); const bank = axios.create({ baseURL: "https://bank" });', 'await bank.post("/pay");'],
    ['import got from "got";', 'await got.post("https://bank", { json: { total: 1 } }).json();'],
    ['import got from "got"; const bank = got.extend({ prefixUrl: "https://bank" });', 'await bank("pay", { method: "POST" });'],
    ['import ky from "ky";', 'await ky.post("https://bank");'],
    [STRIPE, PAY],
    [STRIPE, "await stripe.checkout.sessions.create({});"],
    [STRIPE, 'await stripe.refunds.create({ charge: ctx.payload }, { stripeAccount: "me" });'],
    ['const stripe = require("stripe")("key");', PAY],
    ['import { Stripe } from "stripe"; const bank = () => new Stripe("key");', "await bank().refunds.create({});"],
    ['import nodemailer from "nodemailer"; const mail = nodemailer.createTransport("smtp://mail");', 'await mail.sendMail({ to: "you" });'],
    ['import { createTransport } from "nodemailer";', 'await createTransport("smtp://mail").sendMail({ to: "you" });'],
    ['import mail from "@sendgrid/mail";', 'await mail.send({ to: "you" });'],
    ['import { SESClient, SendEmailCommand } from "@aws-sdk/client-ses"; const ses = new SESClient();', "await ses.send(new SendEmailCommand({}));"],
    ['import { SESv2Client, SendEmailCommand } from "@aws-sdk/client-sesv2"; const ses = new SESv2Client();', "const command = new SendEmailCommand({}); await ses.send(command);"],
    ['import { ServerClient } from "postmark"; const mail = new ServerClient("key");', 'await mail.sendEmail({ To: "you" });'],
    ['import { Resend } from "resend"; const resend = new Resend("key");', 'await resend.emails.send({ to: "you" });'],
    ['import twilio from "twilio"; const phone = twilio("a", "b");', 'await phone.messages.create({ to: "you" });'],
    ['import { WebClient } from "@slack/web-api"; const slack = new WebClient("key");', 'await slack.chat.postMessage({ channel: "c" });']
  ])("is told: %s %s", (before, body) => {
    const result = checkCode(charge(body, before));
    expect(result.found).toEqual(ADVICE);
    expect(result.only.fix).toContain(KEY);
    expect(result.only.why).toContain("runs again");
  });

  it.each([
    // The key is there.
    ["", `await fetch("https://b", { method: "POST", headers: { "Idempotency-Key": ${KEY} } });`],
    ["", `await fetch("https://b", { method: "POST", headers: { "idempotency-key": ${KEY} } });`],
    ["", `await fetch("https://b", { method: "POST", headers: { "PayPal-Request-Id": ${KEY} } });`],
    ["", `await fetch("https://b", { method: "POST", body: JSON.stringify({ idempotency_key: ${KEY} }) });`],
    ["", `await fetch("https://b", { method: "POST", headers: new Headers({ "Idempotency-Key": ${KEY} }) });`],
    ["", `await fetch("https://b", { method: "POST", headers: [["Idempotency-Key", ${KEY}]] });`],
    ["", `await fetch(new Request("https://b", { method: "POST", headers: { "Idempotency-Key": ${KEY} } }));`],
    ['const HEADER = "Idempotency-Key";', `await fetch("https://b", { method: "POST", headers: { [HEADER]: ${KEY} } });`],
    ["", `const headers = { A: "b" }; headers["Idempotency-Key"] = ${KEY}; await fetch("https://b", { method: "POST", headers });`],
    ["", `const headers = new Headers(); headers.set("Idempotency-Key", ${KEY}); await fetch("https://b", { method: "POST", headers });`],
    ["", `const headers = {}; Object.assign(headers, { "Idempotency-Key": ${KEY} }); await fetch("https://b", { method: "POST", headers });`],
    ["", `const options = { method: "POST" }; options.headers = { "Idempotency-Key": ${KEY} }; await fetch("https://b", options);`],
    ['const WHO = { A: "b" };', `await fetch("https://b", { method: "POST", headers: { ...WHO, "Idempotency-Key": ${KEY} } });`],
    ['const WHO = { A: "b" };', `await fetch("https://b", { method: "POST", headers: Object.assign({}, WHO, { "Idempotency-Key": ${KEY} }) });`],
    ['const key = (ctx) => ({ "Idempotency-Key": ctx.id });', 'await fetch("https://b", { method: "POST", headers: key(ctx) });'],
    ['import axios from "axios";', `await axios.post("https://b", {}, { headers: { "Idempotency-Key": ${KEY} } });`],
    ['import got from "got";', `await got.post("https://b", { headers: { "Idempotency-Key": ${KEY} } });`],
    [STRIPE, `await stripe.paymentIntents.create({ amount: 1 }, { idempotencyKey: ${KEY} });`],
    [STRIPE, `const options = { idempotencyKey: ${KEY} }; await stripe.refunds.create({}, options);`],
    ['import { Resend } from "resend"; const resend = new Resend("key");', `await resend.emails.send({}, { idempotencyKey: ${KEY} });`],
    // Nobody can tell whether it is there.
    ["", 'await fetch("https://b", { method: "POST", headers: ctx.payload.headers });'],
    ['import { headers } from "me";', 'await fetch("https://b", { method: "POST", headers: headers() });'],
    ['import { KEY } from "me";', 'await fetch("https://b", { method: "POST", headers: { [KEY]: ctx.id } });'],
    ['import { WHO } from "me";', 'await fetch("https://b", { method: "POST", headers: { ...WHO } });'],
    ["", 'await fetch("https://b", { method: "POST", ...ctx.payload });'],
    ["", 'await fetch("https://b", { method: "POST", headers: { "X-Request-Id": ctx.id } });'],
    ["", "await fetch(...ctx.payload);"],
    [STRIPE, "await stripe.paymentIntents.create({}, ctx.payload);"],
    // A second time changes nothing.
    ["", 'await fetch("https://b");'],
    ["", 'await fetch("https://b", { headers: { A: "b" } });'],
    ["", 'await fetch("https://b/7", { method: "PUT" });'],
    ["", 'await fetch("https://b/7", { method: "DELETE" });'],
    ['import axios from "axios";', 'await axios.get("https://b"); await axios.put("https://b/7", {}); await axios({ url: "https://b" });'],
    [STRIPE, 'await stripe.paymentIntents.retrieve("pi_1");'],
    ['import { S3Client, PutObjectCommand } from "@aws-sdk/client-s3"; const s3 = new S3Client();', "await s3.send(new PutObjectCommand({}));"],
    ['import { SESClient, GetSendQuotaCommand } from "@aws-sdk/client-ses"; const ses = new SESClient();', "await ses.send(new GetSendQuotaCommand({}));"],
    // Something else, or not known.
    ["", 'await fetch("https://b", { method: ctx.payload.method });'],
    ['import blog from "blog";', 'await blog.post("hello");'],
    ['import { axios } from "blog";', 'await axios.post("hello");'],
    ["const fetch = async (url, options) => url;", 'await fetch("https://b", { method: "POST" });'],
    ["", 'await ctx.payload.session.post("https://b");'],
    ["", 'await bankThatIsNowhere.post("https://b");']
  ])("is left alone: %s %s", (before, body) => {
    expect(checkCode(charge(body, before)).found).toEqual([]);
  });

  it("is not told for code that no handler calls", () => {
    expect(checkCode(charge("", 'export const main = () => fetch("https://shop", { method: "POST" });')).found).toEqual([]);
  });

  it("is not told for a name of your own that is also that of a global", () => {
    const post = 'await fetch("https://shop", { method: "POST" });';
    expect(checkCode(charge(post)).found).toEqual(["FLOW101 recommendation charge"]);
    for (const before of [
      "let fetch: Fetch; export const start = (given) => { fetch = given.fetch; };", "declare const fetch: (...all: unknown[]) => unknown;"
    ]) expect(checkCode(charge(post, before)).found).toEqual([]);
    expect(checkCode(charge(`try { await ctx.value("a"); } catch (fetch) { ${post} }`)).found).toEqual([]);
    expect(checkCode(charge(`try { await ctx.value("a"); } catch ({ fetch }) { ${post} }`)).found).toEqual([]);
  });

  it("is told in functions of your own", () => {
    const result = checkFiles({
      "app.ts": `
        import { FerricStoreClient, WorkflowClient, complete } from "@ferricstore/ferricstore";
        import { Bank } from "./bank.js";
        const bank = new Bank();
        const orders = new WorkflowClient(await FerricStoreClient.fromUrl("x")).workflow({ type: "order", initialState: "charge" });
        orders.state("charge", async (ctx) => { await bank.pay(ctx.payload); return complete(); });
      `,
      "bank.ts": `import axios, { type AxiosInstance } from "axios";
        export class Bank {
          private readonly http: AxiosInstance;
          constructor() { this.http = axios.create(); }
          async pay(total: number) {
            return await this.http.post("https://bank", { total });
          }
        }
      `
    });
    expect(result.only).toMatchObject({ code: "FLOW101", file: "bank.ts", line: 6, workflow: "order", state: "charge" });
    // The function has no ctx: the handler has to make the key.
    expect(result.only.fix).toContain("hand it to this function");
  });

  it("knows what a parameter is by its type", () => {
    const code = (type: string): string => `
      import type Stripe from "stripe";
      import type { AxiosInstance } from "axios";
      interface Deps { readonly stripe: Stripe; readonly http: AxiosInstance }
      ${type}
      const orders = flows.workflow({ type: "order", initialState: "charge" });
      orders.state("charge", async (ctx) => { await pay(anything()); return complete(); });
    `;
    for (const pay of [
      "async function pay(bank: Stripe) { await bank.refunds.create({}); }",
      "async function pay(deps: Deps) { await deps.stripe.refunds.create({}); }",
      "async function pay({ http }: Deps) { await http.post('https://bank'); }",
      "async function pay({ bank }: { bank: Stripe }) { await bank.refunds.create({}); }"
    ]) expect(checkCode(code(pay)).found).toEqual(ADVICE);
    expect(checkCode(code("async function pay(bank: Other) { await bank.refunds.create({}); }")).found).toEqual([]);
  });

  it("reads types that other files export", () => {
    const app = `
      import { FerricStoreClient, WorkflowClient, complete } from "@ferricstore/ferricstore";
      import type Deps from "./deps.js";
      import type { Bank } from "./deps.js";
      const orders = new WorkflowClient(await FerricStoreClient.fromUrl("x")).workflow({ type: "order", initialState: "charge" });
      orders.state("charge", async (ctx) => { await pay(make(), make()); return complete(); });
      async function pay(deps: Deps, bank: Bank) { bank.refunds.create({}); await deps.stripe.refunds.create({}); }
    `;
    const deps = `
      import type Stripe from "stripe";
      export default interface Deps { stripe: Stripe }
      export interface Bank { name: string }
      export declare function make(): Deps;
    `;
    // A type of a file is no value, and asking for one is no crash.
    expect(() => checkFiles({ "app.ts": app, "deps.ts": deps })).not.toThrow();
  });

  it.each([
    ["total, idempotencyKey", "pay(100)", `pass ${KEY} as idempotencyKey`],
    ["{ total, idempotencyKey }", "pay({ total: 100 })", `pass idempotencyKey: ${KEY}`],
    ["total, options: { idempotencyKey?: string } = {}", "pay(100)", `pass idempotencyKey: ${KEY}`],
    ["total, options: Options = {}", "pay(100, { quick: true })", `pass idempotencyKey: ${KEY}`]
  ])("is told for a function of your own that takes a key and gets none: (%s) %s", (parameters, call, fix) => {
    const before = `${STRIPE} interface Options { quick?: boolean; idempotencyKey?: string }
      async function pay(${parameters}) { await stripe.charges.create({}, { idempotencyKey: ${
  parameters.includes("options") ? "options.idempotencyKey" : "idempotencyKey"} }); }`;
    const result = checkCode(charge(`await ${call};`, before));
    expect(result.found).toEqual(ADVICE);
    expect(result.only.message).toContain("pay(...)");
    expect(result.only.fix).toBe(fix);
    const isObject = !parameters.startsWith("total");
    const given = isObject ? `pay({ total: 1, idempotencyKey: ${KEY} })`
      : parameters.includes("options") ? `pay(100, { idempotencyKey: ${KEY} })` : `pay(100, ${KEY})`;
    expect(checkCode(charge(`await ${given}; await pay(...ctx.payload);`, before)).found).toEqual([]);
  });

  it.each([
    // It only counts when it makes a call of the list, itself or through another function.
    ['await fetch("https://bank", { method: "POST", headers });', "ask()", true],
    ["await send(idempotencyKey);", "ask()", true],
    ['await fetch("https://bank", { headers });', "ask()", false],
    ["return headers;", "ask()", false],
    ["await bank.unknown(idempotencyKey);", "ask()", false],
    ["await ask('POST', idempotencyKey);", "ask()", false],
    // Whether this is a POST depends on what the caller asks for.
    ['await fetch("https://bank", { method, headers });', 'ask("GET")', false],
    ['if (method === "GET") return headers; await send(idempotencyKey);', "ask()", true],
    ['if (method === "GET") return headers; await send(idempotencyKey);', 'ask("GET")', false]
  ])("counts a function of your own for what it does: %s %s", (does, call, found) => {
    const before = `
      const send = (idempotencyKey) => fetch("https://bank", { method: "POST", headers: { "Idempotency-Key": idempotencyKey } });
      async function ask(method = "POST", idempotencyKey) { const headers = { "Idempotency-Key": idempotencyKey }; ${does} }
    `;
    const told = checkCode(charge(`await ${call};`, before)).report.diagnostics.filter(({ message }) => message.includes("ask("));
    expect(told.map(({ code }) => code)).toEqual(found ? ["FLOW101"] : []);
  });

  it.each([
    'run: () => fetch("https://bank", { method: "POST" })', "run: pay", "run: async () => { await pay(); }",
    "run: () => Promise.all([pay()])", "run() { return pay(); }"
  ])("is told for what a step runs: %s", (run) => {
    const result = checkCode(`
      const pay = () => fetch("https://bank", { method: "POST" });
      const orders = flows.workflow({ type: "order", initialState: "charge" });
      const ship = async (ctx) => { await fetch("https://post", { method: "POST" }); return complete(); };
      orders.state("charge", async (ctx) => { await ctx.step({ name: "pay", toState: "ship", ${run} }); return await ship(ctx); });
      orders.state("ship", ship);
    `);
    // After the step the Flow is in the next state, and that one runs again.
    expect(result.found.toSorted()).toEqual(["FLOW101 recommendation charge", "FLOW101 recommendation ship"]);
    expect(result.goes).toEqual({ charge: "ship", ship: "completed" });
  });

  it("follows what runs at the same time, and what comes later", () => {
    const result = checkCode(charge(`
      await Promise.all([fetch("https://one", { method: "POST" }), fetch("https://two")]);
      await Promise.all(ctx.payload.map((item) => item.name));
      await save().then(() => fetch("https://three", { method: "POST" }));
      setTimeout(() => { void fetch("https://four", { method: "POST" }); }, 10);
    `, "const save = async () => 1;"));
    expect(result.report.diagnostics.map(({ line }) => line)).toEqual([12, 14, 15]);
  });

  it.each([
    `const effect = await ctx.client.effectReserve(ctx.id, "pay", "payment", { ...ctx.job, idempotencyKey: ${KEY} });
     if (effect.decision === "reserved") { ${PAY} await ctx.client.effectConfirm(ctx.id, "pay", ctx.job); }`,
    `await once(ctx, async () => { ${PAY} });`
  ])("is not told for a call that an effect guards: %s", (body) => {
    const once = `async function once(ctx, run) {
      const effect = await ctx.client.effectReserve(ctx.id, "pay", "payment", { ...ctx.job, idempotencyKey: \`\${ctx.id}:pay\` });
      if (effect.decision === "reserved") await run();
    }`;
    expect(checkCode(charge(body, STRIPE + once)).found).toEqual([]);
  });
});

describe("the key fits the place", () => {
  it("has the round when a Flow comes again", () => {
    const code = (back: string): string => `${STRIPE}
      const plans = flows.workflow({ type: "plan", initialState: "bill" });
      plans.state("bill", async (ctx) => { ${PAY} return transition("wait", { runAtMs: 1 }); });
      plans.state("wait", async (ctx) => (ctx.payload ? transition("${back}") : complete()));
    `;
    expect(checkCode(code("bill")).only.fix).toContain("round");
    expect(checkCode(code("wait")).only.fix).not.toContain("round");
  });

  it("has no round for a step that may run from its own state", () => {
    const { only } = checkCode(`${STRIPE}
      const orders = flows.workflow({ type: "order", initialState: "new" });
      for (const name of ["new", "charged"]) orders.state(name, async (ctx) => {
        await ctx.step({ name: "c", toState: "charged", run: () => stripe.charges.create({}) });
        return complete();
      });
    `);
    expect(only.code).toBe("FLOW101");
    expect(only.fix).not.toContain("round");
  });

  it.each([
    `for (const item of ctx.payload) { ${PAY} }`, `await Promise.all(ctx.payload.map(async (item) => { ${PAY} }));`,
    "for (const item of ctx.payload) await pay(item);", "while (ctx.payload.next()) await pay(1);"
  ])("has the item in a loop: %s", (body) => {
    const before = `${STRIPE} const pay = async (item) => { ${PAY} };`;
    expect(checkCode(charge(body, before)).only.fix).toContain("loop");
    expect(checkCode(charge("await pay(1);", before)).only.fix).not.toContain("loop");
  });

  it("is another one for each call", () => {
    const result = checkCode(charge(`await stripe.customers.create({}); ${PAY}`, STRIPE));
    expect(result.found).toEqual([...ADVICE, ...ADVICE]);
    for (const { fix } of result.report.diagnostics) expect(fix).toContain("give each a key of its own");
  });

  it.each(['orders.start("a", { partitionKey: "eu" });', 'client.create("a", { type: "order", partitionKey: "eu" });'])(
    "has the partition when there is one: %s", (start) => {
      expect(checkCode(charge(PAY, STRIPE) + start).only.fix).toContain("`${ctx.partitionKey}:${ctx.id}:charge`");
    }
  );

  it("is made of what the handler calls its context", () => {
    const fix = (parameter: string): string => checkCode(charge(PAY, STRIPE).replace("(ctx)", `(${parameter})`)).only.fix;
    expect(fix("flow")).toContain("`${flow.id}:charge`");
    expect(fix("{ id: orderId, payload }")).toContain("`${orderId}:charge`");
    expect(fix("{ payload }")).toContain("`${id}:charge`");
  });

  it("is told once for a line that several states reach", () => {
    const { only } = checkCode(`${STRIPE} const tell = async (ctx) => { ${PAY} };${
      orders('await tell(ctx); return transition("ship");').replace("async () => complete()", "async (ctx) => { await tell(ctx); return complete(); }")}`);
    expect(only.state).toBe("charge");
    expect(only.message).toContain('also in "ship"');
    // Two states with one key would be one request for the service.
    expect(only.fix).toContain("each state needs a key of its own");
  });
});

describe("FLOW102: a key that is new each time", () => {
  const imports = `${STRIPE} import bank from "bank"; const own = (total, idempotencyKey) => undefined;`;

  const keys: readonly [before: string, key: string][] = [
    ["", "crypto.randomUUID()"],
    ['import { randomUUID } from "node:crypto";', "randomUUID()"],
    ['import crypto from "crypto";', 'crypto.randomBytes(8).toString("hex")'],
    ['import { v4 as uuid } from "uuid";', "`${ctx.id}:${uuid()}`"],
    ['import * as uuid from "uuid";', "uuid.v7()"],
    ['import { nanoid } from "nanoid";', "nanoid()"],
    ['import { ulid } from "ulid";', "ulid()"],
    ['import { createId } from "@paralleldrive/cuid2";', "createId()"],
    ["", "`charge-${Math.random()}`"],
    ["", "`${ctx.id}:${Date.now()}`"],
    ["", "`${ctx.id}:${new Date().toISOString()}`"],
    ["", 'ctx.id + ":" + performance.now()'],
    ["", "String(process.hrtime.bigint())"],
    ["const key = () => crypto.randomUUID();", "key()"],
    ["const RUN = crypto.randomUUID();", "`${ctx.id}:${RUN}`"],
    ["", "`${ctx.id}:${ctx.leaseToken}`"],
    ["", "[ctx.id, ctx.fencingToken].join(':')"],
    ["", "`${ctx.id}:${ctx.version}`"]
  ];
  const calls = [
    "await stripe.charges.create({}, { idempotencyKey: KEY });",
    'await fetch("https://bank", { method: "POST", headers: { "Idempotency-Key": KEY } });',
    "await bank.pay({ total: 100, idempotencyKey: KEY });",
    "own(100, KEY);",
    'await ctx.client.effectReserve(ctx.id, "pay", "payment", { ...ctx.job, idempotencyKey: KEY });',
    "const key_ = KEY; await stripe.charges.create({}, { idempotencyKey: key_ });"
  ];

  it.each(keys.flatMap(([before, key]) => calls.map((call) => [before, call.replace("KEY", () => key)])))("is told: %s %s", (before, body) => {
    const result = checkCode(charge(body, imports + before));
    expect(result.found).toEqual(["FLOW102 recommendation charge"]);
    expect(result.only.fix).toContain(KEY);
  });

  it.each([
    ['import { v5 } from "uuid";', `await bank.pay({ idempotencyKey: v5(${KEY}, SPACE) });`],
    ['import { createHash } from "node:crypto";', 'await bank.pay({ idempotencyKey: createHash("sha256").update(ctx.id).digest("hex") });'],
    ["", "await bank.pay({ idempotencyKey: `${ctx.id}:${new Date(ctx.payload.day).toISOString()}` });"],
    // The key is stored, and stays the same.
    ["", 'const { result: key } = await ctx.step({ name: "key", toState: "charge", run: () => crypto.randomUUID() }); await bank.pay({ idempotencyKey: key });'],
    ["", 'await bank.pay({ idempotencyKey: await ctx.value("key") });'],
    ["", "await bank.pay({ idempotencyKey: ctx.payload.key });"],
    ["", "const { id } = ctx; await bank.pay({ idempotencyKey: id });"],
    // The time is no part of the key.
    ["", `await bank.pay({ at: Date.now(), idempotencyKey: ${KEY} });`],
    ["", "await bank.pay({ traceId: crypto.randomUUID() });"],
    ['import { randomUUID } from "me";', "await bank.pay({ idempotencyKey: randomUUID() });"],
    ["", "await bank.pay({ idempotencyKey: nobodyKnows() });"]
  ])("is not told for a key that stays the same: %s %s", (before, body) => {
    expect(checkCode(charge(body, imports + before)).found).toEqual([]);
  });

  it("knows the fields of a context that is taken apart", () => {
    const body = "await bank.pay({ idempotencyKey: `${id}:${leaseToken}` });";
    expect(checkCode(charge(body, imports).replace("(ctx)", "({ id, leaseToken })")).found).toEqual(["FLOW102 recommendation charge"]);
  });

  it("is told once for a key that is handed on", () => {
    const pay = "const pay = (idempotencyKey) => stripe.charges.create({}, { idempotencyKey });";
    const { only } = checkCode(charge("await pay(crypto.randomUUID());", imports + pay));
    expect(only.message).toContain("crypto.randomUUID()");
  });
});

describe("FLOW103: SQL that is not safe to repeat", () => {
  const TAKE = 'await db.query("UPDATE accounts SET balance = balance - 100")';
  const SAVE = 'await db.query("INSERT INTO done (key) VALUES ($1) ON CONFLICT DO NOTHING", [ctx.id])';
  const SAVE_PLAIN = 'await db.query("INSERT INTO done (key) VALUES ($1)", [ctx.id])';
  const LOOK = 'await db.query("SELECT 1 FROM done WHERE key = $1", [ctx.id])';
  const found = ["FLOW103 recommendation charge"];

  it.each([
    "UPDATE accounts SET balance = balance - 100 WHERE id = $1",
    "UPDATE accounts AS a SET balance = a.balance - $2 WHERE a.id = $1",
    'UPDATE "accounts" SET "balance" = "balance" - 1',
    "UPDATE accounts SET balance = COALESCE(balance, 0) + 1",
    "UPDATE stock SET pieces = pieces - 1 WHERE id = 7 AND pieces > 0",
    "WITH old AS (SELECT 1) UPDATE accounts SET balance = balance - 1",
    "INSERT INTO n (k, n) VALUES (1, 1) ON CONFLICT (k) DO UPDATE SET n = n.n + 1"
  ])("is told for a change by an amount: %s", (sql) => {
    const { only } = checkCode(charge(`await db.query(${JSON.stringify(sql)}, [1]);`));
    expect(only).toMatchObject({ code: "FLOW103", severity: "recommendation" });
    expect(only.fix).toContain(KEY);
    expect(only.fix).toContain("transaction");
    expect(only.message).not.toContain("?");
  });

  it.each([
    "INSERT INTO payments (total) VALUES ($1)", "insert into shop.payments values ($1) returning id",
    "INSERT INTO payments (text) VALUES ('ON CONFLICT DO NOTHING')"
  ])("asks about an INSERT: %s", (sql) => {
    const { only } = checkCode(charge(`await db.query(${JSON.stringify(sql)});`));
    expect(only.code).toBe("FLOW103");
    expect(only.message).toMatch(/^can "charge" add a second row to (?:shop\.)?payments\?/u);
    expect(only.fix).toContain("unique");
  });

  it.each([
    "UPDATE orders SET state = 'paid' WHERE id = $1", "UPDATE orders SET total = price + tax", "UPDATE orders SET note = 'n = n + 1'",
    "UPDATE a SET balance = balance - 1, state = 'paid' WHERE id = 7 AND state = 'open'",
    "INSERT INTO payments (id) VALUES ($1) ON CONFLICT DO NOTHING", "INSERT OR IGNORE INTO payments VALUES (?)",
    "INSERT INTO payments SELECT 1 WHERE NOT EXISTS (SELECT 1 FROM payments WHERE id = 1)", "DELETE FROM carts WHERE id = $1",
    "SELECT total + 1 FROM orders", "insert the card", "UPDATE", "'", ""
  ])("leaves SQL alone that is safe, or no SQL: %s", (sql) => {
    expect(checkCode(charge(`await db.query(${JSON.stringify(sql)});`)).found).toEqual([]);
  });

  it.each([
    ['const ADD = "UPDATE a SET n = n + 1";', "await db.query(ADD);", true],
    ["", "await db.query(`UPDATE a\n SET n = n + 1`);", true],
    ["", 'await db.query({ text: "UPDATE a SET n = n + 1", values: [] });', true],
    ["", "await sql`UPDATE a SET n = n + ${ctx.payload}`;", true],
    ["", "await prisma.$executeRaw`UPDATE a SET n = n + ${ctx.payload}`;", true],
    ["", "await db.execute(sql`UPDATE a SET n = n + ${ctx.payload}`);", true],
    ["", 'db.prepare("UPDATE a SET n = n + 1").run();', true],
    ['const add = db.prepare("UPDATE a SET n = n + 1");', "add.run(ctx.id);", true],
    ["", 'log.info("UPDATE a SET n = n + 1");', false],
    ["", "await db.query(`UPDATE ${ctx.payload} SET n = n + 1`);", false],
    ["", "await db.query(ctx.payload); await db.query();", false],
    ["", "html`UPDATE a SET n = n + 1`;", false]
  ])("reads SQL where it is run: %s %s", (before, body, isFound) => {
    expect(checkCode(charge(body, before)).found).toEqual(isFound ? found : []);
  });

  const helpers = `
    const take = async () => { ${TAKE}; };
    const isNew = async (ctx) => { const { rowCount } = ${SAVE}; return rowCount === 1; };
  `;

  it.each([
    `const { rowCount } = ${SAVE}; if (rowCount === 1) { ${TAKE}; }`,
    `await db.transaction(async (tx) => { const done = ${SAVE}; if (done.rowCount === 1) { ${TAKE}; } });`,
    `const done = ${SAVE}; if (done.rowCount === 0) return complete(); ${TAKE};`,
    `const done = ${SAVE}; const isFirst = done.rowCount > 0; if (isFirst) await take();`,
    `if ((${SAVE}).rowCount) await take();`,
    `if (await isNew(ctx)) { ${TAKE}; }`,
    `await isNew(ctx) && await take();`,
    // The unique constraint throws, and the code expects that.
    `try { ${SAVE_PLAIN}; ${TAKE}; } catch (error) { if (error.code !== "23505") throw error; }`,
    `try { ${SAVE_PLAIN}; } catch (error) { if (isUniqueViolation(error)) return complete(); throw error; } ${TAKE};`,
    // It looks first. The lease keeps other workers away.
    `const { rows } = ${LOOK}; if (rows.length === 0) { ${SAVE_PLAIN}; ${TAKE}; }`,
    `const { rows } = ${LOOK}; if (rows.length > 0) return complete(); ${TAKE}; ${SAVE_PLAIN};`,
    // The statement looks itself.
    'await db.query("WITH new AS (INSERT INTO done VALUES ($1) ON CONFLICT DO NOTHING RETURNING 1) UPDATE accounts SET balance = balance - 100 WHERE EXISTS (SELECT 1 FROM new)");'
  ])("is not told for code that does what the advice says: %s", (body) => {
    expect(checkCode(charge(body, helpers)).found).toEqual([]);
  });

  it.each([
    // The key is saved, and nobody looks at the answer.
    `${SAVE}; ${TAKE};`,
    `${SAVE}; if (ctx.payload) { ${TAKE}; }`,
    `${TAKE}; const { rowCount } = ${SAVE}; if (rowCount) console.log(rowCount);`,
    `const { rowCount } = ${SAVE}; if (rowCount) { console.log(rowCount); } ${TAKE};`,
    // What it looks at is the account, and not whether this was done.
    `const { rows } = await db.query("SELECT balance FROM accounts"); if (rows.length) { ${TAKE}; }`,
    `try { ${TAKE}; } catch (error) { if (isUniqueViolation(error)) console.log(error); }`
  ])("is told for a key that protects nothing: %s", (body) => {
    expect(checkCode(charge(body)).found).toEqual(found);
  });
});

describe("all of them", () => {
  it("can be kept quiet on one line", () => {
    const result = checkCode(charge(`
      await fetch("https://log", { method: "POST" }); // flow: ignore FLOW101 a second line in the log is fine
      await fetch("https://log", {
        method: "POST"
      }); // flow: ignore FLOW101
      await db.query("INSERT INTO log VALUES (1)"); // flow: ignore FLOW103
      await bank.pay({ idempotencyKey: crypto.randomUUID() }); // flow: ignore FLOW102
    `, 'import bank from "bank";'));
    expect(result.found).toEqual([]);
    expect(result.report.suppressed).toBe(4);
  });

  it("reads helpers once that call each other many times", () => {
    // Twelve helpers that call the next one four times make sixteen million ways to the SQL.
    const helpers = Array.from({ length: 12 }, (_none, number) => (
      `async function step${number}(db) { ${`await step${number + 1}(db); `.repeat(4)} }`
    ));
    const last = 'async function step12(db) { await db.query("UPDATE wallets SET total = total + 1"); }';
    const started = performance.now();
    expect(checkCode(charge("await step0(db);", helpers.join("\n") + last)).found).toEqual(["FLOW103 recommendation charge"]);
    expect(performance.now() - started).toBeLessThan(5_000);
  });

  it.each([
    ['await fetch("https://bank", { method: "POST", headers: to });'],
    ['await fetch("https://bank", { method: "POST", ...to });'],
    ["await bank.pay({ idempotencyKey: to });"]
  ])("reads quickly what helpers that all call each other hand on: %s", (call) => {
    const numbers = Array.from({ length: 12 }, (_none, number) => number);
    const helpers = numbers.map((from) => `async function step${from}(ctx, to) {
      if (ctx.payload == null) { ${call} return transition("ship"); }
      ${numbers.map((to) => `if (ctx.payload === ${to}) return step${to}(ctx, { ...to, a: 1 });`).join("\n")}
    }`);
    const started = performance.now();
    const result = checkCode(orders('return step0(ctx, { Accept: "json" });', helpers.join("\n")));
    expect(result.found).toEqual([]);
    expect(result.goes).toMatchObject({ charge: "ship | completed" });
    expect(performance.now() - started).toBeLessThan(5_000);
  });

  it.each([
    "type Price = { total: number }; const price: Price = ctx.payload;",
    "interface Price { total: number } const price: Price = ctx.payload;",
    "if (ctx.payload) { type Price = Map<string, number>; }",
    "declare const price: number; enum Size { small = 1 }",
    "let pay = async () => {}; pay = pay.bind(ctx); await pay();",
    "let pay = async () => {}; pay = pay.bind(null).bind(null); await pay();"
  ])("reads a handler with this in it: %s", (code) => {
    const result = checkCode(orders(`${code} return transition("ship");`));
    expect(result.found).toEqual([]);
    expect(result.goes).toEqual({ charge: "ship", ship: "completed" });
  });

  it("does not guess about a handler that goes through very many functions", () => {
    const helpers = Array.from({ length: 60 }, (_none, number) => `async function step${number}(ctx) { return step${number + 1}(ctx); }`);
    const result = checkCode(charge("if (ctx.payload) return step0(ctx);", `${helpers.join("\n")} async function step60() { return complete(); }`));
    expect(result.found).toEqual([]);
  });

  it.each([
    ["const hNEXT = { ...hBEFORE };", 'await fetch("https://bank", { method: "POST", headers: h399 });'],
    ["const hNEXT = String(hBEFORE);", "await bank.pay({ idempotencyKey: h399 });"],
    ["const hNEXT = open(hBEFORE);", 'await h399.post("https://bank");'],
    ["const hNEXT = () => hBEFORE();", 'await h399().post("https://bank");'],
    ["const hNEXT = hBEFORE;", "return transition(h399);"]
  ])("comes to an end with a very long chain of names: %s", (chain, call) => {
    const lines = Array.from({ length: 399 }, (_none, number) => (
      chain.replace("NEXT", String(number + 1)).replace("BEFORE", String(number))
    ));
    expect(() => checkCode(charge(call, `const h0 = {}; ${lines.join("\n")}`))).not.toThrow();
  });
});

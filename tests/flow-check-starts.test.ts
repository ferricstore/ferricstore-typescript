/** FLOW002 in the code that starts Flows, when the handlers are in another file. */
import { describe, expect, it } from "vitest";
import { checkCode, checkFiles, PRELUDE, type Checked } from "./flow-check-support.js";

const WORKER = `
  const orders = flows.workflow({ type: "order", initialState: "charge" });
  orders.state("charge", async () => transition("ship"));
  orders.state("ship", async () => complete());
`;

const startedBy = (code: string, worker = WORKER): Checked => (
  checkFiles({ "worker.ts": PRELUDE + worker, "shop.ts": PRELUDE + code })
);

describe("FLOW002 where Flows are started", () => {
  it.each([
    {
      name: "a workflow", state: "chrage", line: 1,
      code: 'const orders = flows.workflow({ type: "order", initialState: "chrage" });\nawait orders.start("1");',
      message: 'Flows start in "chrage", which has no handler', fix: 'write "charge"'
    },
    {
      name: "a workflow without a first state", state: "queued", line: 1,
      code: 'const orders = flows.workflow({ type: "order" });\nawait orders.start("1");',
      message: 'no initialState is given, so Flows start in "queued", with no handler', fix: 'such as "charge"'
    },
    {
      name: "a start with its own state", state: "chrage", line: 2,
      code: 'const orders = flows.workflow({ type: "order", initialState: "charge" });\nawait orders.start("1", { state: "chrage" });',
      message: 'this starts a Flow of type "order" in "chrage", which has no handler', fix: 'write "charge"'
    },
    {
      name: "a client", state: "chrage", line: 1,
      code: 'await client.create("1", { type: "order", state: "chrage" });',
      message: 'this starts a Flow of type "order" in "chrage", which has no handler', fix: 'write "charge"'
    },
    {
      name: "a client without a state", state: "queued", line: 1,
      code: 'await client.create("1", { type: "order" });',
      message: 'this starts a Flow of type "order" in "queued", which has no handler', fix: 'state: "charge"'
    },
    {
      name: "many at once", state: "queued", line: 1,
      code: 'await client.createMany(undefined, [{ id: "1" }], { type: "order" });',
      message: 'this starts a Flow of type "order" in "queued", which has no handler', fix: 'state: "charge"'
    },
    {
      name: "a client that a function gets", state: "queued", line: 1,
      code: 'export const buy = (store: FerricStoreClient) => store.enqueue("1", { type: "order" });',
      message: 'this starts a Flow of type "order" in "queued", which has no handler', fix: 'state: "charge"'
    }
  ])("tells a state without a handler: $name", ({ code, state, line, message, fix }) => {
    const result = startedBy(code);
    expect(result.found).toEqual([`FLOW002 error ${state}`]);
    expect(result.only).toMatchObject({ file: "shop.ts", line: PRELUDE.split("\n").length - 1 + line, message });
    expect(result.only.fix).toContain(fix);
  });

  it.each([
    ["a workflow", 'await flows.workflow({ type: "order", initialState: "charge" }).start("1");'],
    ["a client", 'await client.create("1", { type: "order", state: "ship" });'],
    ["another type", 'await client.create("1", { type: "note", state: "wriet" });'],
    ["no Flow", 'export const orders = flows.workflow({ type: "order" });'],
    ["each start names its state", 'const o = flows.workflow({ type: "order" });\nawait o.start("1", { state: "ship" });'],
    ["said", 'await flows.workflow({ type: "order", initialState: "bank" }).start("1"); // flow: external'],
    ["said at a client", 'await client.create("1", { type: "order", state: "bank" }); // flow: external'],
    ["kept quiet", 'await client.create("1", { type: "order" }); // flow: ignore FLOW002 a script moves it'],
    ["with more options", 'await client.create("1", { type: "order", ...more });'],
    ["something else", 'import { table } from "shop-database";\ntable.create({ id: 1 }, { type: "order", state: "new" });']
  ])("is silent where they are handled: %s", (_name, code) => {
    expect(startedBy(code).found).toEqual([]);
  });

  it("warns about a state that a Flow perhaps starts in", () => {
    expect(startedBy(`export const buy = (fast) => client.create("1", {
      type: "order", state: fast ? "charge" : "chrage"
    });`).found).toEqual(["FLOW002 error chrage"]);
    expect(startedBy('export const buy = (store) => store.create("1", { type: "order", state: "chrage" });').found)
      .toEqual(["FLOW002 warning chrage"]);
    expect(startedBy('export const buy = (state) => client.create("1", { type: "order", state });').found).toEqual([]);
  });

  it("needs no first state for a worker that starts nothing", () => {
    const worker = WORKER.replace(', initialState: "charge"', "");
    const shop = (first: string): string => `await flows.workflow({ type: "order", initialState: "${first}" }).start("1");`;
    expect(startedBy(shop("charge"), worker).found).toEqual([]);
    expect(startedBy(shop("chrage"), worker).found).toEqual(["FLOW002 error chrage"]);
    // Nothing comes to "charge" then.
    const late = startedBy(shop("ship"), worker);
    expect(late.found).toEqual(["FLOW004 warning charge"]);
    expect(late.only.why).toContain('from "ship"');
  });

  it("tells one wrong start once, and each of several", () => {
    expect(checkCode(`
      const orders = flows.workflow({ type: "order" });
      orders.state("charge", async () => complete());
      await client.create("1", { type: "order" });
    `).found).toEqual(["FLOW002 error queued"]);
    expect(startedBy(`
      const orders = flows.workflow({ type: "order" });
      await orders.start("1");
      await client.create("2", { type: "order" });
      await orders.start("3", { state: "chrage" });
    `).found).toEqual(["FLOW002 error queued", "FLOW002 error queued", "FLOW002 error chrage"]);
  });
});

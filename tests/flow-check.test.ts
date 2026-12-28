/**
 * What `ferricstore-check` finds in workflow code, and what it must leave alone.
 *
 * Each rule has code that breaks it and similar code that is right. The code that is right matters
 * most: whoever is told that correct code is wrong, a person or an AI, will break it.
 */
import { describe, expect, it } from "vitest";
import { checkCode, checkFiles, orders } from "./flow-check-support.js";

const SDK = 'import { FerricStoreClient, WorkflowClient, complete, transition } from "@ferricstore/ferricstore";\n';

const WAITING = `
  const refunds = flows.workflow({ type: "refund", initialState: "ask" });
  refunds.state("ask", async () => transition("waiting"));
  refunds.state("pay", async () => complete());
`;

const PHOTOS = `
  const photos = flows.workflow({ type: "photo", initialState: "split" })
    .state("split", (ctx) => waitForChildren(ctx.payload.map((id) => ({ id, type: "part" })), {
      waitState: "resizing", success: "publish", failure: "FAILURE", OPTIONS
    }))
    .state("publish", async () => complete());
`;

describe("FLOW001: a state without a handler", () => {
  it("is an error that names the state that was meant", () => {
    const result = checkCode(orders('return transition("shipp");'));
    // Only the typo is told, not that "ship" is never reached: that is the same mistake.
    expect(result.found).toEqual(["FLOW001 error charge"]);
    expect(result.only).toMatchObject({ workflow: "order", state: "charge", file: "app.ts", line: 10 });
    expect(result.only.message).toContain('"shipp"');
    expect(result.only.fix).toContain('write "ship"');
    // Whoever corrects it must also hear that a state may wait on purpose.
    expect(result.only.fix).toContain("// flow: external");
  });

  it("is silent about a workflow that fits together", () => {
    const result = checkCode(orders(`
      if (ctx.payload.busy) return retry({ error: "busy" });
      if (ctx.payload.declined) return fail({ error: "declined" });
      if (ctx.payload.closing) return release();
      return transition("ship");
    `));
    expect(result.found).toEqual([]);
    expect(result.goes).toEqual({ charge: "ship | failed | retry | release", ship: "completed" });
  });

  it("knows that a signal leaves a state", () => {
    const result = checkCode(`${WAITING}
      export const approve = (id) => refunds.signal(id, { signal: "yes", ifState: "waiting", transitionTo: "pay" });
    `);
    expect(result.found).toEqual([]);
    expect(result.goes).toMatchObject({ waiting: "pay" });
  });

  it("finds the signal in another file", () => {
    const web = `export const approve = (client, id) => client.signal(id, {
      signal: "yes", ifState: ["waiting", "late"], transitionTo: "pay"
    });`;
    expect(checkFiles({ "app.ts": `${SDK}const flows = new WorkflowClient(null);${WAITING}`, "web.ts": web }).found).toEqual([]);
  });

  it("is not helped by a signal for another state", () => {
    const result = checkCode(`${WAITING}
      refunds.signal("refund-1", { signal: "yes", ifState: "asked", transitionTo: "pay" });
    `);
    expect(result.found).toEqual(["FLOW001 error ask"]);
  });

  it("is a warning when a signal cannot be read", () => {
    const result = checkCode(`${WAITING}
      export const move = (id, where, to) => refunds.signal(id, { signal: "moved", ifState: where, transitionTo: to });
    `);
    expect(result.found).toEqual(["FLOW001 warning ask"]);
  });

  it("reads a function that sends signals at each of its calls", () => {
    const move = `
      const move = (id, where, to) => refunds.signal(id, { signal: "moved", ifState: where, transitionTo: to });
    `;
    expect(checkCode(`${WAITING}${move}await move("refund-1", "waiting", "pay");`).found).toEqual([]);
    expect(checkCode(`${WAITING}${move}await move("refund-1", "asked", "pay");`).found).toEqual(["FLOW001 error ask"]);
  });

  it("warns about a signal of a client to a state that nothing handles", () => {
    const code = (to: string): string => `${orders('return transition("no_card");')}
      client.signal("order-1", { signal: "card", ifState: "no_card", transitionTo: "${to}" });`;
    // It may be for a Flow of another program that has a state of this name.
    const result = checkCode(code("payment"));
    expect(result.found).toEqual(["FLOW001 warning no_card"]);
    expect(checkCode(code("ship")).found).toEqual([]);
  });

  it("is an error for a signal of the workflow itself", () => {
    const result = checkCode(`${WAITING}
      refunds.signal("refund-1", { signal: "yes", ifState: "waiting", transitionTo: "payy" });
    `);
    expect(result.found).toContain("FLOW001 error waiting");
  });

  it("can be told that a state is external", () => {
    expect(checkCode(WAITING).found).toEqual(["FLOW001 error ask"]);
    // Where the Flow goes from "waiting" is not known, so nobody can say that "pay" is not reached.
    expect(checkCode(WAITING, "waiting").found).toEqual([]);
    expect(checkCode(WAITING.replace('"waiting"));', '"waiting")); // flow: external')).found).toEqual([]);
    const own = WAITING.replace('"waiting"));', '"waiting")); /* flow: external */');
    expect(checkCode(own).found).toEqual([]);
  });

  it.each([
    'await client.claimDue("refund", { state: "waiting", worker: "robot" })',
    'await client.claimJobs("refund", { states: ["waiting", "late"], worker: "robot" })',
    'new QueueClient(client).queue({ type: "refund", state: "waiting" })'
  ])("counts a loop of your own as a handler: %s", (call) => {
    expect(checkCode(`${WAITING}${call};`).found).toEqual([]);
    expect(checkCode(`${WAITING}${call.replace('"refund"', '"other"')};`).found).toEqual(["FLOW001 error ask"]);
  });

  it.each(["completed", "failed", "cancelled", "running"])("knows that the server refuses a move to %s", (state) => {
    for (const line of [`return transition("${state}");`, `await ctx.advance("${state}");`, `await ctx.flow.transition("${state}");`]) {
      const result = checkCode(orders(line, 'client.create("a", { type: "order", state: "ship" });'));
      expect(result.found).toEqual(["FLOW001 error charge"]);
      expect(result.only.message).toContain("refuses");
      expect(result.only.fix).toMatch(/^write (?:return|a state of your own)/u);
    }
  });

  it("knows that children may end their parent", () => {
    const result = checkCode(PHOTOS.replace("FAILURE", "failed").replace("OPTIONS", ""));
    expect(result.found).toEqual([]);
    expect(result.goes).toEqual({ split: "resizing", resizing: "publish | failed", publish: "completed" });
  });

  it("finds the state after a failed child", () => {
    const result = checkCode(PHOTOS.replace("FAILURE", "give_up").replace("OPTIONS", ""));
    expect(result.found).toEqual(["FLOW001 error resizing"]);
    expect(result.only.message).toContain('"give_up"');
  });

  it.each([
    ['onChildFailed: "ignore"', []],
    ['onChildFailed: "ignore", wait: "all"', []],
    ['onChildFailed: "fail_parent"', ["FLOW001 error resizing"]],
    // When every child failed, there is no first one that went well.
    ['onChildFailed: "ignore", wait: "any"', ["FLOW001 error resizing"]],
    ["onChildFailed: setting()", ["FLOW001 error resizing"]],
    ['onChildFailed: "ignore", wait: setting()', ["FLOW001 error resizing"]]
  ])("knows whether a failed child counts: %s", (options, found) => {
    expect(checkCode(PHOTOS.replace("FAILURE", "lost").replace("OPTIONS", options)).found).toEqual(found);
  });

  it("follows children that are started at once", () => {
    const result = checkCode(orders(`
      await ctx.flow.spawnChildren([{ id: "a", type: "part" }], {
        waitState: "packing", success: "ship", failure: "lost"
      });
    `));
    expect(result.found).toEqual(["FLOW001 error packing"]);
    expect(result.goes).toEqual({ charge: "packing", packing: "ship | lost", ship: "completed", lost: "" });
    const alone = checkCode(orders('await ctx.flow.spawnChildren([{ id: "a", type: "part" }], { wait: "none", success: "ship" });'));
    expect(alone.goes).toEqual({ charge: "ship", ship: "completed" });
  });

  it.each([
    ['import { transition as go } from "@ferricstore/ferricstore";', 'return go("shipp");'],
    ['import * as sdk from "@ferricstore/ferricstore";', 'return sdk.transition("shipp");'],
    ['import sdk from "@ferricstore/ferricstore";', 'return sdk.transition("shipp");'],
    ['const { transition: go } = require("@ferricstore/ferricstore");', 'return go("shipp");'],
    ['const sdk = require("@ferricstore/ferricstore");', 'return sdk.transition("shipp");'],
    ["const go = transition;", 'return go("shipp");'],
    ["const to = (name) => transition(name);", 'return to("shipp");']
  ])("knows every way to import transition: %s", (before, body) => {
    expect(checkCode(before + orders(body)).found).toEqual(["FLOW001 error charge"]);
  });

  it("leaves a transition of another library alone", () => {
    const result = checkCode(`import { transition as animate } from "motion"; ${orders('animate("fast"); return transition("ship");')}`);
    expect(result.found).toEqual([]);
  });

  it.each([
    ['const SHIP = "ship";', "SHIP"],
    ['const STATES = { ship: "ship" } as const;', "STATES.ship"],
    ['const STATES = Object.freeze({ ship: "ship" });', "STATES.ship"],
    ['enum States { Ship = "ship" }', "States.Ship"],
    ['class States { static readonly ship = "ship"; }', "States.ship"],
    ['const PREFIX = "sh";', "`${PREFIX}ip`"],
    ['const PREFIX = "sh";', 'PREFIX + "ip"'],
    ["", '"ship" as const'],
    ["", '"ship" satisfies string']
  ])("reads the names of states: %s %s", (before, target) => {
    const result = checkCode(before + orders(`return transition(${target});`).replace('state("ship"', `state(${target}`));
    expect(result.found).toEqual([]);
    expect(result.goes).toEqual({ charge: "ship", ship: "completed" });
  });

  it("reads names and handlers of other files", () => {
    const result = checkFiles({
      "src/app.ts": `${SDK}
        import { SHIP } from "./states.js";
        import * as steps from "./steps/index.js";
        import pack from "./pack.js";
        export const orders = new WorkflowClient(null).workflow({ type: "order", initialState: "charge" });
        orders.state("charge", steps.charge).state(SHIP, steps.ship).state("pack", pack);
      `,
      "src/states.ts": 'export const SHIP = "ship";',
      "src/steps/index.ts": 'export * from "./charge.js"; export { send as ship } from "./ship.js";',
      "src/steps/charge.ts": `${SDK} export async function charge() { return transition("pack"); }`,
      "src/steps/ship.ts": `${SDK} export const send = async () => complete();`,
      "src/pack.ts": `${SDK} import { SHIP } from "./states.js"; export default async () => transition(SHIP);`
    });
    expect(result.found).toEqual([]);
    expect(result.goes).toEqual({ charge: "pack", pack: "ship", ship: "completed" });
  });

  it("joins the workflows of one type", () => {
    const other = `
      const packing = flows.workflow({ type: "order" });
      packing.state("pack", async () => transition("ship"));
    `;
    const start = 'client.create("a", { type: "order", state: "charge" });';
    expect(checkCode(orders('return transition("pack");')).found).toContain("FLOW001 error charge");
    expect(checkCode(orders('return transition("pack");') + other + start).found.filter((each) => each.startsWith("FLOW001"))).toEqual([]);
  });

  it.each([
    "orders.state(name, async () => complete());",
    "orders.state(names[0], async () => complete());",
    "for (const name of names()) orders.state(name, async () => complete());"
  ])("is a warning when there are handlers with names that cannot be read: %s", (line) => {
    const result = checkCode(orders('return transition("pack");', `const names = () => process.argv; const name = process.argv[2]; ${line}`));
    expect(result.found).toEqual(["FLOW001 warning charge"]);
    expect(result.report.views[0]?.complete).toBe(false);
  });

  it("is an error when the wait has a time but nothing handles the state", () => {
    const result = checkCode(orders('return transition("wait", { runAtMs: Date.now() + 60_000 });').replace('orders.state("ship"', 'orders.state("queued"'));
    expect(result.found).toContain("FLOW001 error charge");
    expect(result.report.diagnostics.find(({ code }) => code === "FLOW001")?.fix).toContain("runs when the time has come");
  });
});

describe("handlers", () => {
  it.each([
    ["a loop over a list", 'for (const name of ["pack", "ship"]) orders.state(name, async () => complete());'],
    ["forEach", '["pack", "ship"].forEach((name) => orders.state(name, async () => complete()));'],
    ["a table", 'for (const [name, run] of Object.entries({ pack: done, ship: done })) orders.state(name, run);'],
    ["a list of tables", 'for (const each of [{ name: "pack", run: done }, { name: "ship", run: done }]) orders.state(each.name, each.run);'],
    ["a function", 'const add = (name, run) => { orders.state(name, run); }; add("pack", done); add("ship", done);'],
    ["a function that gets the workflow", 'const add = (flow) => { flow.state("pack", done); flow.state("ship", done); }; add(orders);'],
    ["a chain", 'orders.state("pack", done).state("ship", done);'],
    ["a bound method", 'class Shop { done() { return complete(); } add() { orders.state("pack", this.done.bind(this)).state("ship", this.done); } } new Shop().add();'],
    ["a class method in an arrow", 'class Shop { done() { return complete(); } add() { orders.state("pack", () => this.done()).state("ship", (ctx) => this.done(ctx)); } }']
  ])("are found in %s", (_name, more) => {
    const result = checkCode(`
      const orders = flows.workflow({ type: "order", initialState: "charge" });
      const done = async () => complete();
      orders.state("charge", async (ctx) => (ctx.payload ? transition("pack") : transition("ship")));
      ${more}
    `);
    expect(result.found).toEqual([]);
    expect(result.goes).toEqual({ charge: "pack | ship", pack: "completed", ship: "completed" });
  });

  it("may be added to a workflow that a parameter gives", () => {
    const code = (state: string): string => `
      export function add(orders) {
        orders.state("charge", async () => transition("${state}"));
        orders.state("ship", async () => complete());
      }
    `;
    expect(checkCode(code("ship")).found).toEqual([]);
    // Other code may handle it, because nothing shows which workflow this is.
    expect(checkCode(code("shipp")).found).toEqual(["FLOW001 warning charge"]);
    expect(checkCode(`${code("shipp")} add(flows.workflow({ type: "order", initialState: "charge" }));`).found)
      .toEqual(["FLOW001 error charge"]);
  });

  describe("may call a method of an object that only its type is known of", () => {
    const shop = `
      export class Shop {
        constructor(private readonly depot: Depot) {}
        async charge(ctx) { return this.depot.charge(ctx); }
      }
      class Depot { async charge(ctx) { return transition("shipp"); } }
    `;
    const states = `
      const orders = flows.workflow({ type: "order", initialState: "charge" });
      orders.state("charge", async (ctx) => shop.charge(ctx));
      orders.state("ship", async () => complete());
    `;

    it.each([
      ["a parameter", `export function register(flows: WorkflowClient, shop: Shop) { ${states} }`],
      ["a parameter in a table", `export function register({ shop }: { shop: Shop }) { ${states} }`],
      ["a field of a parameter", `interface Deps { shop: Shop } export function register(deps: Deps) { ${states.replace("shop.", "deps.shop.")} }`],
      ["a declared variable", `declare const shop: Shop; ${states}`],
      ["a variable that gets it later", `let shop: Shop | undefined; export const start = (given) => { shop = given.make(); }; ${states.replace("shop.", "shop!.")}`],
      ["what something else makes", `const shop: Shop = container().get(Shop); ${states}`],
      ["what a cast says", `const shop = container().get("shop") as Shop; ${states}`],
      ["a field", `export class App { @Inject() private readonly shop!: Shop; start() { ${states.replace("shop.", "this.shop.")} } }`]
    ])("%s", (_name, code) => {
      const result = checkCode(`import { container, Inject } from "wiring"; ${shop} ${code}`);
      expect(result.found).toEqual(["FLOW001 error charge"]);
      expect(result.unread).toEqual([]);
    });

    it("a class of another file", () => {
      const result = checkFiles({
        "app.ts": `import { WorkflowClient, complete } from "@ferricstore/ferricstore";
          import type { Shop } from "./shop.js";
          export function register(flows: WorkflowClient, shop: Shop) { ${states} }`,
        "shop.ts": `import { transition } from "@ferricstore/ferricstore"; ${shop}`
      });
      expect(result.found).toEqual(["FLOW001 error charge"]);
    });

    it("but not when other classes may stand in its place", () => {
      const app = `export function register(flows: WorkflowClient, shop: Shop) { ${states} }`;
      for (const other of [
        `${shop} export class Fake extends Shop { override async charge(ctx) { return transition("ship"); } }`,
        "export abstract class Shop { abstract charge(ctx: unknown): Promise<Outcome>; }",
        "export interface Shop { charge(ctx: unknown): Promise<Outcome> }"
      ]) {
        const result = checkCode(`${other} ${app}`);
        expect(result.found).toEqual([]);
        expect(result.unread).toEqual(["what this returns"]);
      }
    });
  });

  it("may be in a class that extends Workflow", () => {
    const code = (state: string): string => `
      import { Workflow } from "@ferricstore/ferricstore";
      class Orders extends Workflow {
        constructor(client) {
          super(client, { type: "order", initialState: "charge" });
          this.state("charge", (ctx) => this.charge(ctx));
          this.state("ship", async () => complete());
        }
        async charge(ctx) { return transition("${state}"); }
      }
    `;
    expect(checkCode(code("ship")).goes).toEqual({ charge: "ship", ship: "completed" });
    expect(checkCode(code("shipp")).found).toEqual(["FLOW001 error charge"]);
  });

  it("count once for each state, and the last one is used", () => {
    const result = checkCode(orders('return transition("lost");', 'orders.state("charge", async () => transition("ship"));'));
    expect(result.found).toEqual([]);
  });

  it("may be made by a function of your own", () => {
    const result = checkCode(`
      const orders = flows.workflow({ type: "order", initialState: "charge" });
      const goingTo = (next) => async (ctx) => (ctx.payload ? fail() : transition(next));
      orders.state("charge", goingTo("pack")).state("pack", goingTo("shipp"));
    `);
    expect(result.found).toEqual(["FLOW001 error pack"]);
    expect(result.goes).toMatchObject({ charge: "pack | failed", pack: "shipp | failed" });
  });

  it("may be wrapped", () => {
    const result = checkCode(`
      const logged = (run) => async (ctx) => { console.log(ctx.id); return await run(ctx); };
      const orders = flows.workflow({ type: "order", initialState: "charge" });
      orders.state("charge", logged(async () => transition("ship")));
      orders.state("ship", logged(async (ctx) => (ctx.payload ? complete() : transition("lost"))));
    `);
    expect(result.found).toEqual(["FLOW001 error ship"]);
    expect(result.goes).toMatchObject({ charge: "ship", ship: "lost | completed" });
  });

  it("may be wrapped by another package", () => {
    const result = checkCode(`
      import { traced } from "tracing";
      const orders = flows.workflow({ type: "order", initialState: "charge" });
      orders.state("charge", traced("charge", async () => transition("shipp")));
      orders.state("ship", async () => complete());
    `);
    expect(result.found).toEqual(["FLOW001 error charge"]);
  });

  it("cannot be read when another package makes them", () => {
    const result = checkCode(`
      import { charge } from "steps";
      const orders = flows.workflow({ type: "order", initialState: "charge" });
      orders.state("charge", charge).state("ship", async () => complete());
    `);
    expect(result.found).toEqual([]);
    expect(result.unread).toEqual(["the handler"]);
    expect(result.goes).toEqual({ charge: "?", ship: "completed" });
  });
});

describe("FLOW002: the state a Flow starts in", () => {
  it("needs a handler", () => {
    const code = orders('return transition("ship");').replace('initialState: "charge"', 'initialState: "chrage"');
    const result = checkCode(code);
    expect(result.found).toEqual(["FLOW002 error chrage"]);
    expect(result.only.fix).toContain('write "charge"');
    expect(result.report.views[0]?.states.every(({ reached }) => reached == null)).toBe(true);
  });

  it("is queued when nothing is said", () => {
    const code = orders('return transition("ship");').replace(', initialState: "charge"', "");
    const result = checkCode(code);
    expect(result.found).toEqual(["FLOW002 error queued"]);
    expect(result.only.message).toContain("no initialState is given");
    expect(result.only.fix).toBe('set initialState to the first state, such as "charge"');
    expect(checkCode(code.replaceAll('"charge"', '"queued"')).found).toEqual([]);
  });

  it("may wait for a signal, or be external", () => {
    const code = orders('return transition("ship");').replace('initialState: "charge"', 'initialState: "waiting"');
    expect(checkCode(`${code} orders.signal("a", { signal: "go", ifState: "waiting", transitionTo: "charge" });`).found).toEqual([]);
    expect(checkCode(code.replace("});\n    orders.state(\"charge\"", "}); // flow: external\n    orders.state(\"charge\"")).found).toEqual([]);
  });

  it("does not matter when every start names its state", () => {
    const code = orders('return transition("ship");').replace(', initialState: "charge"', "");
    expect(checkCode(`${code} await orders.start("a", { state: "charge" });`).found).toEqual([]);
    expect(checkCode(`${code} await orders.start("a", { state: "charge" }); await orders.start("b");`).found)
      .toEqual(["FLOW002 error queued"]);
  });

  it("does not matter in a program that only starts Flows", () => {
    const result = checkCode('await flows.workflow({ type: "order", initialState: "charge" }).start("order-1");');
    expect(result.report.views).toEqual([]);
  });

  it("is always queued for a child", () => {
    const code = (first: string): string => `
      const films = flows.workflow({ type: "film", initialState: "start" });
      const scenes = flows.workflow({ type: "scene", initialState: "${first}" });
      films.state("start", (ctx) => waitForChildren(ctx.payload.map((name) => ({ id: \`\${ctx.id}:\${name}\`, type: "scene" })), {
        waitState: "rendering", success: "join", failure: "join"
      }));
      films.state("join", async () => complete());
      scenes.state("${first}", async () => complete());
    `;
    const result = checkCode(code("render"));
    expect(result.found).toEqual(["FLOW002 error queued"]);
    expect(result.only).toMatchObject({ workflow: "scene" });
    expect(result.only.message).toContain("children");
    expect(checkCode(code("queued")).found).toEqual([]);
    expect(checkCode(code("render").replaceAll('type: "scene" }))', "type: ctx.payload.type }))")).found).toEqual([]);
  });
});

describe("FLOW003: no way to an end", () => {
  const loop = (first: string, second: string): string => `
    const orders = flows.workflow({ type: "order", initialState: "poll" });
    orders.state("poll", async (ctx) => { ${first} return transition("wait"); });
    orders.state("wait", async (ctx) => { ${second} });
  `;

  it("is an error when nothing waits", () => {
    const result = checkCode(loop("", 'return transition("poll");'));
    expect(result.found).toEqual(["FLOW003 error poll"]);
    expect(result.only.message).toContain('"wait"');
  });

  it("is a warning when it waits, because that may be meant", () => {
    const code = loop("", 'return transition("poll", { runAtMs: Date.now() + 60_000 });');
    const result = checkCode(code);
    expect(result.found).toEqual(["FLOW003 warning poll"]);
    expect(result.only.fix).toContain("// flow: ignore FLOW003");
    expect(checkCode(code.replace('orders.state("poll"', '// flow: ignore FLOW003\norders.state("poll"')).found).toEqual(["FLOW003 warning poll"]);
    const ignored = checkCode(code.replace("async (ctx) => {  return", "async (ctx) => { // flow: ignore FLOW003\n return"));
    expect(ignored.found).toEqual([]);
    expect(ignored.report.suppressed).toBe(1);
  });

  it.each([
    "if (ctx.payload) return complete();", "if (ctx.payload) return fail();", "if (ctx.payload) return retry();",
    "if (ctx.payload) return release();", "if (ctx.payload) return;", "if (ctx.payload) return { done: true };",
    'if (ctx.payload) throw new Error("late");', "if (ctx.payload) await ctx.flow.complete();",
    "if (ctx.payload) await ctx.client.cancel(ctx.id, { leaseToken: ctx.leaseToken });", "if (ctx.payload) return unknown(ctx);",
    "if (ctx.payload) await library.finish(ctx);"
  ])("has a way out with %s", (line) => {
    expect(checkCode(`import * as library from "library"; import unknown from "unknown"; ${loop(line, 'return transition("poll");')}`).found
      .filter((found) => found.startsWith("FLOW003"))).toEqual([]);
  });

  it("has a way out with a signal", () => {
    const signal = 'orders.signal("a", { signal: "stop", ifState: "wait", transitionTo: "done" }); orders.state("done", async () => complete());';
    expect(checkCode(loop("", 'return transition("poll");') + signal).found).toEqual([]);
  });

  it("may have a way out in a wrapper of another package", () => {
    const code = loop("", 'return transition("poll");');
    const wrapped = code.replace(/state\("wait", (async \(ctx\) => \{.*\})\);/u, 'state("wait", limited($1));');
    expect(checkCode(`import { limited } from "limits"; ${wrapped}`).found).toEqual([]);
  });
});

describe("FLOW004: a state that is never reached", () => {
  it("is a warning", () => {
    const result = checkCode(orders("return complete();"));
    expect(result.found).toEqual(["FLOW004 warning ship"]);
    expect(result.only.why).toContain('"charge"');
    expect(result.report.views[0]?.states.map(({ reached }) => reached)).toEqual([true, false]);
  });

  it("is told once for a chain of states", () => {
    const more = 'orders.state("pack", async () => transition("ship"));';
    expect(checkCode(orders("return complete();", more)).found).toEqual(["FLOW004 warning pack"]);
  });

  it.each([
    'await orders.start("a", { state: "ship" });',
    'await client.create("a", { type: "order", state: "ship" });',
    'await client.createMany("eu", [{ id: "a" }], { type: "order", state: "ship" });',
    'await client.signal("a", { signal: "x", transitionTo: "ship" });',
    "await client.signal(\"a\", { signal: \"x\", transitionTo: process.argv[2] });",
    'await client.scheduleCreate("s", { target: { type: "order", state: "ship" } });',
    'await client.installPolicy("order", { retry: { maxRetries: 3, exhaustedTo: "ship" } });'
  ])("knows the other ways into a state: %s", (more) => {
    expect(checkCode(orders("return complete();", more)).found).toEqual([]);
  });

  it("follows used up retries", () => {
    const code = orders("return complete();").replace("    });\n    orders.state(\"ship\"", "    }, { retryPolicy: { maxRetries: 3, exhaustedTo: \"ship\" } });\n    orders.state(\"ship\"");
    const result = checkCode(code);
    expect(result.found).toEqual([]);
    expect(result.goes).toEqual({ charge: "ship | completed", ship: "completed" });
  });

  it("is silent when something cannot be read", () => {
    expect(checkCode(`import next from "next-step"; ${orders("return next(ctx);")}`).found).toEqual([]);
    expect(checkCode(orders("return transition(ctx.payload.next);")).found).toEqual(["FLOW005 warning charge"]);
  });

  it.each(["completed", "failed", "cancelled", "running"])("finds a handler of %s, a state of the server", (state) => {
    const result = checkCode(orders('return transition("ship");', `orders.state("${state}", async () => complete());`));
    expect(result.found).toEqual([`FLOW004 warning ${state}`]);
    expect(result.only.message).toContain("never runs");
  });
});

describe("FLOW005: a target that cannot be read", () => {
  it("is a warning", () => {
    const result = checkCode(orders("return transition(ctx.payload.next);"));
    expect(result.found).toEqual(["FLOW005 warning charge"]);
    expect(result.unread).toEqual(["the name of the next state"]);
  });

  it.each([
    ["", 'ctx.payload ? "ship" : "pack"'],
    ['const NEXT = { yes: "ship", no: "pack" };', "NEXT[ctx.payload]"],
    ['const NEXT = Object.freeze({ yes: "ship", no: "pack" });', "NEXT[ctx.payload]"],
    ['const NEXT = ["ship", "pack"];', "NEXT[ctx.payload]"],
    ['const NEXT = new Map([["yes", "ship"], ["no", "pack"]]);', "NEXT.get(ctx.payload)"],
    ['const next = (paid) => { if (paid) return "ship"; return "pack"; };', "next(ctx.payload)"],
    ['const next = (paid): "ship" | "pack" => paid.next;', "next(ctx.payload)"],
    ['type Next = "ship" | "pack";', "ctx.payload.next as Next"],
    ['enum Next { Ship = "ship", Pack = "pack" }', "Next[ctx.payload]"]
  ])("can be one of a few names: %s %s", (before, target) => {
    const result = checkCode(before + orders(`return transition(${target});`, 'orders.state("pack", async () => complete());'));
    expect(result.found).toEqual([]);
    expect(result.goes).toEqual({ charge: "ship | pack", ship: "completed", pack: "completed" });
  });

  it("gives no error for a variable with several values", () => {
    const result = checkCode(orders('let next = "ship"; if (ctx.payload) next = "pack"; return transition(next);'));
    expect(result.found).toEqual(["FLOW001 warning charge"]);
  });
});

describe("FLOW006: an outcome that is not returned", () => {
  it.each([
    'if (ctx.payload) { transition("ship"); }', 'transition("ship");', "complete();", 'await transition("ship");', "ctx.payload && fail();"
  ])("is an error: %s", (line) => {
    const result = checkCode(orders(line));
    expect(result.found.filter((each) => each.startsWith("FLOW006"))).toHaveLength(line.startsWith("ctx") ? 0 : 1);
  });

  it("says how to correct it", () => {
    const { only } = checkCode(orders('transition("ship");'));
    expect(only).toMatchObject({ code: "FLOW006", severity: "error" });
    expect(only.message).toBe('"charge" builds transition("ship") but does not return it');
    expect(only.fix).toBe('return transition("ship")');
  });

  it("is also one of a function of your own", () => {
    const { only } = checkCode(orders("decide(ctx);", 'function decide(ctx) { return ctx.payload ? transition("ship") : fail(); }'));
    expect(only).toMatchObject({ code: "FLOW006", severity: "error", state: "charge" });
    expect(only.message).toContain("calls decide(ctx)");
  });

  it("is a warning when the handler answers later", () => {
    const result = checkCode(orders('decide(ctx); return transition("ship");', "function decide(ctx) { return ctx.payload ? fail() : undefined; }"));
    expect(result.found).toEqual(["FLOW006 warning charge"]);
  });

  it("leaves helpers alone that return nothing of interest", () => {
    const result = checkCode(orders('log(ctx); save(ctx); return transition("ship");', `
      function log(ctx) { console.log(ctx.id); }
      async function save(ctx) { if (ctx.payload) return complete(); }
    `));
    expect(result.found).toEqual([]);
  });

  it("does not matter for what a promise gives", () => {
    const result = checkCode(orders('return await Promise.resolve(transition("ship"));'));
    expect(result.found).toEqual([]);
    expect(result.goes).toMatchObject({ charge: "ship" });
  });
});

describe("the way an outcome takes", () => {
  it.each([
    'const next = transition("ship"); return next;',
    'let next; if (ctx.payload) { next = transition("ship"); } else { next = transition("ship"); } return next;',
    'const next = ctx.payload ? transition("ship") : transition("ship"); return next;',
    'return ctx.payload ?? transition("ship");',
    'const early = check(ctx); if (early) return early; return transition("ship"); function check() { return null; }',
    'return choose(transition("ship")); function choose(next) { return next; }',
    'return { yes: transition("ship") }.yes;',
    'const table = { yes: () => transition("ship"), no: () => transition("ship") }; return table.yes();',
    'return await db.transaction(async (tx) => { await tx.save(); return transition("ship"); });',
    'return save().then(() => transition("ship")); async function save() {}',
    'try { return transition("ship"); } finally { console.log("done"); }',
    'switch (ctx.payload) { case 1: case 2: return transition("ship"); default: return transition("ship"); }',
    'for (;;) { if (ctx.payload) return transition("ship"); }',
    'while (true) { const next = transition("ship"); return next; }',
    'do { return transition("ship"); } while (true);',
    'const [next] = [transition("ship")]; return transition("ship");',
    'outer: for (const each of ctx.payload) { for (;;) { break outer; } } return transition("ship");',
    "return NEXT;",
    'const answer = {}; answer.next = transition("ship"); return answer.next;',
    'const all = []; all.push(transition("ship")); return all[0];',
    'await audit(transition("ship")); return transition("ship"); async function audit(next) { console.log(next); }',
    'await ctx.flow.transition("ship");',
    'const { flow } = ctx; await flow.transition("ship");'
  ])("is followed: %s", (body) => {
    const result = checkCode(`const NEXT = transition("ship"); ${orders(body)}`);
    expect(result.found).toEqual([]);
    expect(result.goes.charge?.split(" | ").filter((way) => way !== "completed")).toEqual(["ship"]);
  });

  it("ends the Flow for a plain value or nothing", () => {
    expect(checkCode(orders("return { paid: true };")).goes).toMatchObject({ charge: "completed" });
    expect(checkCode(orders("await ctx.client.get(ctx.id);")).goes).toMatchObject({ charge: "completed" });
    expect(checkCode(orders('if (ctx.payload) return transition("ship");')).goes).toMatchObject({ charge: "ship | completed" });
  });

  it("goes on after an error that is caught", () => {
    const result = checkCode(orders('try { await pay(ctx.id); return complete(); } catch (error) { return transition("ship"); }'));
    expect(result.goes).toMatchObject({ charge: "ship | completed" });
  });

  it("knows a destructured context, and a context with another name", () => {
    expect(checkCode(orders("").replace("async (ctx) => {", 'async ({ flow }) => { await flow.transition("ship");')).goes).toMatchObject({ charge: "ship" });
    expect(checkCode(orders("").replace("async (ctx) => {", 'async (job) => { await job.advance("ship"); return complete();')).goes).toEqual({ charge: "ship", ship: "completed" });
  });

  it("follows the context into functions of your own", () => {
    const result = checkCode(orders('return await move({ ctx, to: "ship" });', "async function move({ ctx, to }) { await ctx.flow.transition(to); }"));
    expect(result.goes).toMatchObject({ charge: "ship" });
  });

  it("follows functions that are told where to go", () => {
    const go = "async function go(ctx, to, other = 'lost') { return ctx.payload ? transition(to) : transition(other); }";
    expect(checkCode(orders('return go(ctx, "ship", "ship");', go)).found).toEqual([]);
    expect(checkCode(orders('return go(ctx, "ship");', go)).found).toEqual(["FLOW001 error charge"]);
  });
});

describe("steps", () => {
  const step = 'const step = await ctx.step({ name: "pay", toState: "charged", run: () => pay(ctx.id) });';
  const charged = 'orders.state("charged", async () => transition("ship")); async function pay(id) { return id; }';

  it("move the Flow while the handler goes on", () => {
    const result = checkCode(orders(`${step} return transition("ship");`, charged));
    expect(result.found).toEqual([]);
    expect(result.goes).toEqual({ charge: "charged", charged: "ship", ship: "completed" });
  });

  it("need a handler for the state they go to", () => {
    const result = checkCode(orders(`${step} return transition("ship");`, "async function pay(id) { return id; }"));
    expect(result.found).toEqual(["FLOW001 error charge"]);
    expect(result.only.why).toContain("if the worker dies");
  });

  it("may leave the rest to the next handler", () => {
    const next = 'orders.state("charged", async () => transition("ship"));';
    const result = checkCode(orders('await ctx.advance("charged");', next));
    expect(result.goes).toMatchObject({ charge: "charged" });
  });

  it("have not moved the Flow when the result was stored before", () => {
    // `applied` is false in another run of "charged": the Flow is still there.
    const code = orders(`${step} if (!step.applied) return transition("ship"); return step;`, charged);
    expect(checkCode(code).goes).toEqual({ charge: "charged | ship", charged: "ship", ship: "completed" });
    const both = orders(`${step} return step.applied ? step : transition("ship");`, charged);
    expect(checkCode(both).goes).toMatchObject({ charge: "charged | ship" });
  });

  it("keep their state in a loop and in a try", () => {
    const more = 'orders.state("a", async () => complete()); orders.state("b", async () => complete());';
    const result = checkCode(orders('for (const to of ["a", "b"]) { await ctx.advance(to); } return transition("ship");', more));
    expect(result.found).toEqual([]);
    expect(result.goes.a?.split(" | ")).toContain("b");
  });

  it("run code whose outcome is a value", () => {
    const result = checkCode(orders('return await ctx.step({ name: "pay", toState: "ship", run: () => transition("lost") });'));
    expect(result.found).toEqual([]);
  });
});

describe("the context in the hands of others", () => {
  it("makes the end of the handler unknown", () => {
    const result = checkCode(`import { finish } from "finishing"; ${orders("return finish(ctx);")}`);
    expect(result.found).toEqual([]);
    expect(result.unread).toEqual(["what this returns"]);
  });

  it("does not matter for its parts", () => {
    const result = checkCode(`import { save } from "database"; ${orders('await save(ctx.id, ctx.payload); return transition("ship");')}`);
    expect(result.unread).toEqual([]);
    expect(result.goes).toMatchObject({ charge: "ship" });
  });
});

describe("functions that are not followed to an end", () => {
  const SHOP = `
    class Logged {
      constructor(private readonly shop: Logged) {}
      async pay(ctx) { return this.shop.pay(ctx); }
      async total(ctx) { return this.shop.total(ctx); }
    }
    const shop: Logged = openShop();
  `;

  it("are no loop when an object hands its work to another one", () => {
    const paid = checkCode(SHOP + orders("return shop.pay(ctx);"));
    expect(paid.found).toEqual([]);
    expect(paid.unread).toEqual(["what this returns"]);
    const counted = checkCode(SHOP + orders('const total = await shop.total(ctx); return transition("ship");'));
    expect(counted.found).toEqual([]);
    expect(counted.unread).toEqual([]);
    expect(counted.goes).toMatchObject({ charge: "ship" });
  });

  it("are read quickly when they all call each other", () => {
    const numbers = Array.from({ length: 40 }, (_none, number) => number);
    const helpers = numbers.map((from) => `async function step${from}(ctx, headers, client) {
      await axios.post("https://example.com", {}, { headers });
      await client.create({ id: ctx.id, type: "order", state: "ship" });
      ${numbers.slice(1).map((to) => `if (ctx.payload === ${to}) return step${(from + to) % 40}(ctx, headers, client);`).join("\n")}
      return complete();
    }`);
    const code = `import axios from "axios";\n${helpers.join("\n")}`;
    const started = performance.now();
    const result = checkCode(code + orders('return step0(ctx, { "Idempotency-Key": ctx.id }, client);'));
    expect(performance.now() - started).toBeLessThan(5_000);
    expect(result.found).toEqual([]);
    expect(result.unread).toEqual(["what this returns"]);
  });

  it("have variables of their own each time that they run", () => {
    const kinds = Array.from({ length: 12 }, (_none, number) => number);
    const started = performance.now();
    const result = checkCode(`import { rebuild } from "elsewhere"; ${orders(`
      const cache = new Map();
      const visit = (node) => {
        const cached = cache.get(node);
        if (cached != null) return cached;
        const inner = parts(node);
        const mapped = rebuild(inner, ctx);
        cache.set(node, mapped);
        return mapped;
      };
      const parts = (node) => {
        switch (node.kind) {
          ${kinds.map((kind) => `case ${kind}: {
            const left${kind} = visit(node.left);
            const right${kind} = visit(node.right);
            return left${kind} === node.left ? node : rebuild(node, left${kind}, right${kind});
          }`).join("\n")}
          default: return node;
        }
      };
      visit(ctx.payload);
      return transition("ship");
    `)}`);
    expect(performance.now() - started).toBeLessThan(5_000);
    expect(result.found).toEqual([]);
    expect(result.goes).toMatchObject({ charge: "ship" });
  });

  it("are followed again with what they gave to a variable", () => {
    const result = checkCode(orders(`
      let next = complete();
      const visit = async (count) => {
        if (count === 0) return next;
        next = transition("ship");
        return visit(count - 1);
      };
      return visit(ctx.payload);
    `));
    expect(result.goes).toMatchObject({ charge: "ship | completed" });
  });

  it("are not guessed at when there are very many", () => {
    const helpers = Array.from({ length: 60 }, (_none, number) => `async function step${number}(ctx) { return step${number + 1}(ctx); }`);
    const result = checkCode(`${helpers.join("\n")} async function step60() { return transition("ship"); } ${orders("return step0(ctx);")}`);
    expect(result.found).toEqual([]);
    expect(result.unread).toEqual(["what this returns"]);
  });

  it.each([
    "return first(ctx);", "return second(ctx);", "await second(ctx); return first(ctx);", 'return longer(ctx, "a");'
  ])("leave nothing unread when they call each other: %s", (code) => {
    const result = checkCode(`
      async function first(ctx) { if (ctx.payload == null) return transition("ship"); return second(ctx); }
      async function second(ctx) { return first(ctx); }
      async function longer(ctx, text) { if (ctx.payload == null) return transition("ship"); return longer(ctx, text + "x"); }
      ${orders(code)}
    `);
    expect(result.unread).toEqual([]);
    expect(result.goes).toMatchObject({ charge: "ship" });
  });
});

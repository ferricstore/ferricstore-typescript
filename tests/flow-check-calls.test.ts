/**
 * What a handler returns when that comes from a call: followed, or said to be unknown.
 *
 * Nothing is guessed. A handler that seems to complete, and does not, makes the overview wrong and
 * tells that later states are never reached.
 */
import { describe, expect, it } from "vitest";
import { checkCode, orders } from "./flow-check-support.js";

const RULES = `
  const paid = (order) => transition("ship");
  function declined(order, why = "no") { return fail({ error: why }); }
  const RULES = { paid, declined };
  const LISTED = new Map([["paid", paid], ["declined", declined]]);
`;
const after = (before: string, body: string): string => `${before}\n${orders(body)}`;

describe("what a call gives", () => {
  it.each([
    ["a table", RULES, "return RULES[ctx.payload.kind](ctx.payload);", "ship | failed"],
    ["one of a table", RULES, 'return RULES["paid"](ctx.payload);', "ship"],
    ["a table with a default", RULES, "return (RULES[ctx.payload.kind] ?? paid)(ctx.payload);", "ship | failed"],
    ["a Map", RULES, "return LISTED.get(ctx.payload.kind)!(ctx.payload);", "ship | failed"],
    ["a name for one of a Map", RULES, "const rule = LISTED.get(ctx.payload.kind) ?? paid;\nreturn rule(ctx.payload);", "ship | failed"],
    ["a name for one of a table", RULES, "const rule = RULES[ctx.payload.kind];\nreturn await rule(ctx.payload);", "ship | failed"],
    ["a table of outcomes", 'const NEXT = { paid: transition("ship"), declined: fail({ error: "no" }) };',
      "return NEXT[ctx.payload.kind];", "ship | failed"],
    ["a table of names for outcomes", 'const SHIP = transition("ship");\nconst NEXT = { paid: SHIP };',
      "return NEXT[ctx.payload.kind];", "ship"],
    ["a Map of outcomes", 'const SHIP = transition("ship");\nconst NEXT = new Map([["paid", SHIP]]);',
      'return NEXT.get(ctx.payload.kind) ?? fail({ error: "no" });', "ship | failed"],
    ["bind", `${RULES}const refuse = declined.bind(null, "order");`, "return refuse();", "failed"],
    ["bind of an outcome", 'const go = transition.bind(null, "ship");', "return go();", "ship"],
    ["several at once", RULES, "const [next] = await Promise.all([paid(ctx.payload), ctx.client.get(ctx.id)]);\nreturn next;", "ship"],
    ["a name that gets another one", RULES, "let rule = paid;\nif (ctx.payload.late) rule = declined;\nreturn rule(ctx.payload);", "ship | failed"],
    ["one or the other", RULES, "return (ctx.payload.late ? declined : paid)(ctx.payload);", "ship | failed"],
    ["one of a list", RULES, "for (const rule of [paid, declined]) if (ctx.payload.kind) return rule(ctx.payload);\nreturn retry();",
      "ship | failed | retry"],
    ["the first of a race", RULES, "return Promise.race([paid(ctx.payload), declined(ctx.payload)]);", "ship | failed"],
    ["a promise and then", RULES, "return paid(ctx.payload).then((next) => next);", "ship"],
    ["bind that gives the state", "const go = (state, order) => transition(state);", 'return go.bind(null, "ship")(ctx.payload);', "ship"],
    ["a table that may not have it", 'const NEXT = { paid: fail({ error: "no" }) };', 'return NEXT[ctx.payload.kind] ?? transition("ship");', "ship | failed"],
    ["what a constructor gets", `class Rules { constructor(private readonly next) {} get() { return this.next; } }
      const rules = new Rules(transition("ship"));`, "return rules.get();", "ship"],
    ["an object of your own", 'class Router { next(order) { return transition("ship"); } }\nconst router = new Router();',
      "return router.next(ctx.payload);", "ship"]
  ])("is followed: %s", (_name, before, body, ways) => {
    const result = checkCode(after(before, body));
    expect(result.goes.charge).toBe(ways);
    expect(result.unread).toEqual([]);
    expect(result.found).toEqual(ways.includes("ship") ? [] : ["FLOW004 warning ship"]);
  });

  it.each([
    ["another package", 'import { decide } from "rules";', "return decide(ctx.payload);"],
    ["a module of another package", 'import * as rules from "rules";', "return await rules.decide(ctx.payload);"],
    ["an outcome of another package", 'import { NEXT } from "rules";', "return NEXT;"],
    ["a table of another package", 'import { NEXT } from "rules";', "return NEXT[ctx.payload.kind];"],
    ["functions of another package", 'import { RULES } from "rules";', "return RULES[ctx.payload.kind](ctx.payload);"],
    ["an object of another package", 'import { Router } from "rules";\nconst router = new Router();',
      "return router.next(ctx.payload);"],
    ["made before", 'import { decide } from "rules";\nconst NEXT = { paid: decide("paid") };', "return NEXT[ctx.payload.kind];"],
    ["by way of a variable", 'import { decide } from "rules";', "const next = await decide(ctx.payload);\nreturn next;"],
    ["by way of a part", 'import { decide } from "rules";', "const { next } = await decide(ctx.payload);\nreturn next;"],
    ["several at once", 'import { decide } from "rules";', "const [next] = await Promise.all([decide(ctx.payload)]);\nreturn next;"],
    ["the first of a race", 'import { decide } from "rules";', "return Promise.race([decide(ctx.payload)]);"],
    ["a promise and then", 'import { decide } from "rules";', "return decide(ctx.payload).then((next) => next);"],
    ["a table with more in it", 'import { MORE } from "rules";\nconst RULES = { ...MORE, paid: () => complete() };',
      "return RULES[ctx.payload.kind](ctx.payload);"],
    ["or something else", 'import { decide } from "rules";', "return await decide(ctx.payload) ?? complete();"],
    ["by way of your own function", 'import { decide } from "rules";\nconst ask = (order) => decide(order);',
      "return ask(ctx.payload);"]
  ])("is not guessed at: %s", (_name, before, body) => {
    const result = checkCode(after(before, body));
    expect(result.found).toEqual([]);
    expect(result.unread).toEqual(["what this returns"]);
    expect(result.goes.charge).toMatch(/\?$/u);
  });

  it("is not guessed at for an object that a class gets", () => {
    const result = checkCode(`
      class Orders {
        constructor(private readonly router: Router) {}
        add(orders) {
          orders.state("charge", async (ctx) => this.router.next(ctx.payload));
          orders.state("ship", async () => complete());
        }
      }
      new Orders(router).add(flows.workflow({ type: "order", initialState: "charge" }));
    `);
    expect(result.found).toEqual([]);
    expect(result.unread).toEqual(["what this returns"]);
  });

  it.each([
    ["the language itself", "", "return JSON.parse(ctx.payload);"],
    ["data that it read", "", "const order = JSON.parse(ctx.payload);\nreturn order.total();"],
    ["the payload", "", "return ctx.payload.total();"],
    ["a name for the payload", "", "const { payload } = ctx;\nreturn payload.lines.pop();"],
    ["the payload in your own function", "const total = (order) => order.total();", "return total(ctx.payload);"],
    ["a text", "", 'return "a,b".normalize();'],
    ["what fetch gives", "", 'const answer = await fetch("https://example.com");\nreturn await answer.json();'],
    ["a module of Node", 'import { readFile } from "node:fs/promises";', 'return (await readFile("a")).toString();'],
    ["a known package", 'import axios from "axios";', 'return await axios.get("https://example.com");'],
    ["an object of your own class", "class Receipt {}", "return new Receipt();"],
    ["the client", "", "return await ctx.client.get(ctx.id);"],
    ["a client of your own", "", "return await client.get(ctx.id);"],
    ["a table with an answer in it", 'import { decide } from "rules";', "return { answer: await decide(ctx.payload) };"],
    ["a table with something of another package", 'import { price } from "rules";\nconst PRICES = { cup: price("cup") };', "return PRICES;"],
    ["a table of data", "const PRICES = { cup: 5 };", "return PRICES[ctx.payload.item];"],
    ["a text with an answer in it", 'import { decide } from "rules";', "return `${await decide(ctx.payload)}`;"],
    ["an answer that is not used", 'import { decide } from "rules";', "await decide(ctx.payload);\nreturn undefined;"],
    ["an answer that is only looked at", 'import { decide } from "rules";', "if (await decide(ctx.payload)) return 1;\nreturn 2;"]
  ])("is a plain value: %s", (_name, before, body) => {
    const result = checkCode(after(before, body));
    expect(result.goes.charge).toBe("completed");
    expect(result.unread).toEqual([]);
    expect(result.found).toEqual(["FLOW004 warning ship"]);
  });

  it("follows what each handler is made of", () => {
    const result = checkCode(`
      const orders = flows.workflow({ type: "order", initialState: "charge" });
      const then = (next, decide) => async (ctx) => ctx.payload.late ? decide() : next;
      orders.state("charge", then(transition("ship"), () => fail({ error: "no" })));
      orders.state("ship", then(complete(), () => retry()));
    `);
    expect(result.goes).toEqual({ charge: "ship | failed", ship: "completed | retry" });
    expect(result.found).toEqual([]);
  });

  it("counts a return in finally, and not the one before it", () => {
    const result = checkCode(orders('try { return transition("nowhere"); } finally { return transition("ship"); }'));
    expect(result.found).toEqual([]);
    expect(result.goes.charge).toBe("ship");
  });
});

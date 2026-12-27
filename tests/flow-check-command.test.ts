import { mkdirSync, mkdtempSync, readFileSync, readdirSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { basename, dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { main } from "../src/check/cli.js";
import { asText } from "../src/check/report.js";
import { CODES } from "../src/check/results.js";
import { collectExamples, documentationPages, importer, type DocumentationExample } from "./documentation/examples.js";
import { checkCode, checkFiles, orders, type Checked } from "./flow-check-support.js";

const repositoryRoot = fileURLToPath(new URL("..", import.meta.url));
const SDK = 'import { FerricStoreClient, WorkflowClient, complete, transition } from "@ferricstore/ferricstore";\n';
const START = `${SDK}const flows = new WorkflowClient(await FerricStoreClient.fromUrl("ferric://127.0.0.1:6388"));\n`;
const typo = 'return transition("shipp");';

/** An example with the imports that it leaves out. To find those takes a second or two, once. */
let importing: ((example: DocumentationExample) => string) | undefined;
const complete = (example: DocumentationExample): string => (importing ??= importer(repositoryRoot))(example);

describe("comments", () => {
  it("ignores one rule on one line", () => {
    const { found, report } = checkCode(orders(`${typo} // flow: ignore FLOW001`));
    expect([found, report.suppressed]).toEqual([[], 1]);
    expect(checkCode(orders('return transition(\n"shipp" // flow: ignore FLOW001\n);')).found).toEqual([]);
  });

  it("ignores only the rule it names", () => {
    expect(checkCode(orders(`${typo} // flow: ignore FLOW003`)).found).toEqual(["FLOW001 error charge"]);
    expect(checkCode(orders(`${typo} // flow: ignore FLOW003, FLOW001 it is a test`)).found).toEqual([]);
  });

  it.each(["ignore", "ignore all", "exernal", "ignore FLOW999"])("says that %j does nothing", (comment) => {
    const { found, report } = checkCode(orders(`${typo} // flow: ${comment}`));
    expect(found).toEqual(["FLOW000 warning", "FLOW001 error charge"]);
    expect(report.diagnostics[0]?.message).toBe(`"// flow: ${comment}" does nothing`);
  });

  it("leaves other comments and strings alone", () => {
    const told = ["FLOW001 error charge"];
    expect(checkCode(orders(`${typo} // flow: this is about water`)).found).toEqual(told);
    expect(checkCode(orders(`console.log("// flow: ignore FLOW001"); ${typo}`)).found).toEqual(told);
    expect(checkCode(orders(`${typo} /* flow: ignore FLOW001 */`)).found).toEqual([]);
  });

  it("is about the handler when it stands at the handler", () => {
    const again = 'return transition("think", { runAtMs: Date.now() + 1_000 });';
    const code = (first: string, body: string): string => `
      const agent = flows.workflow({ type: "agent", initialState: "think" });
      agent.state("think", async () => { ${first}
        ${body}
      });`;
    expect(checkCode(code("", again)).found).toEqual(["FLOW003 warning think"]);
    expect(checkCode(code("// flow: ignore FLOW003 until it is cancelled", again)).found).toEqual([]);
    expect(checkCode(code("", `${again} // flow: ignore FLOW003`)).found).toEqual(["FLOW003 warning think"]);
  });
});

describe("the command", () => {
  let folder = "";

  beforeEach(() => {
    folder = mkdtempSync(join(tmpdir(), "flow-check-"));
    vi.spyOn(process, "cwd").mockReturnValue(folder);
  });

  afterEach(() => {
    vi.restoreAllMocks();
    rmSync(folder, { recursive: true });
  });

  /** Write the files and run the command on some of them. */
  function run(files: Readonly<Record<string, string>>, ...args: string[]): { code: number; complaints: string; out: string } {
    for (const [name, text] of Object.entries(files)) {
      mkdirSync(dirname(join(folder, name)), { recursive: true });
      writeFileSync(join(folder, name), text);
    }
    let [out, complaints] = ["", ""];
    const code = main(args.map((arg) => arg.startsWith("/") ? join(folder, arg) : arg), {
      out: (text) => { out += text; },
      complain: (text) => { complaints += text; }
    });
    return { code, out: out.replaceAll(`${folder}/`, ""), complaints: complaints.replaceAll(`${folder}/`, "") };
  }

  describe("finds the code behind the name of a folder", () => {
    const app = (from: string): string => `${START}import { NEXT } from "${from}";
const orders = flows.workflow({ type: "order", initialState: "charge" });
orders.state("charge", async () => transition(NEXT));
`;
    const states = 'export const NEXT = "shipp";\n';
    it.each([
      ["paths", "@/states", "src/states.ts", { "tsconfig.json": '{ "compilerOptions": { "paths": { "@/*": ["./src/*"] } } }' }],
      ["paths of another file", "@/states", "src/states.ts", {
        "tsconfig.json": '{ "extends": "./base.json" } // ours', "base.json": '{ "compilerOptions": { "paths": { "@/*": ["./src/*"] } } }'
      }],
      ["baseUrl", "states", "src/states.ts", { "tsconfig.json": '{ "compilerOptions": { "baseUrl": "src" } }' }],
      ["imports", "#states", "src/states.ts", { "package.json": '{ "imports": { "#states": { "default": "./src/states.js" } } }' }],
      ["imports with the name twice", "#own/states", "src/states/states.ts", {
        "package.json": '{ "imports": { "#own/*": "./src/*/*.js" } }'
      }]
    ])("in %s", (_how, from, file, config) => {
      const { code, out } = run({ ...config, "app.ts": app(from), [file]: states }, "/");
      expect(out).toContain('"charge" goes to "shipp"');
      expect(code).toBe(1);
    });
  });

  it("shows the workflow and how to correct it", () => {
    const code = `${START}
const orders = flows.workflow({ type: "order", initialState: "charge" });
orders.state("charge", async () => transition("waiting"));
orders.state("ship", async () => complete());
orders.state("lost", async () => transition("shipp"));
await flows.client.signal("order-1", { signal: "paid", ifState: "waiting", transitionTo: "ship" });
`;
    expect(run({ "app.ts": code }, "/")).toEqual({ code: 1, complaints: "", out: `order (app.ts:4)
  charge -> waiting
  waiting -> ship  (no handler: a signal moves it on)
  ship -> completed
  lost -> shipp  (never reached)
  shipp  (no handler: nothing here moves it on)

app.ts:7: error FLOW001: "lost" goes to "shipp", which has no handler
  why: no worker takes a Flow in this state, so it stays there
  fix: write "ship" if that is what you mean, or add a handler for it. If the Flow waits there on purpose, for a signal or another program, add no handler, which would end the wait: mark the line with // flow: external

app.ts:7: warning FLOW004: no Flow comes to "lost"
  why: nothing leads there from "charge"
  fix: go to it from another state, or remove it when no Flow is in it any more

1 workflow, 1 error, 1 warning, 0 recommendations, 0 suppressed, 0 not checked
` });
  });

  it("writes JSON with what a program needs", () => {
    const { code, out } = run({ "app.ts": START + orders(typo) }, "--json", "/app.ts");
    const data = JSON.parse(out) as { diagnostics: object[]; graph: { states: object[] }[] };
    expect(code).toBe(1);
    expect(data).toMatchObject({ workflows: 1, errors: 1, suppressed: 0, not_checked: 0, unread: [] });
    expect(Object.keys(data.diagnostics[0] ?? {}).sort()).toEqual([
      "code", "file", "fix", "line", "message", "severity", "state", "why", "workflow"
    ]);
    expect(Object.keys(data.graph[0] ?? {}).sort()).toEqual(["complete", "file", "initial_state", "line", "states", "workflow"]);
    expect(Object.keys(data.graph[0]?.states[0] ?? {}).sort()).toEqual([
      "ends", "line", "next", "note", "reached", "reads", "state"
    ]);
  });

  it("takes states that other programs leave", () => {
    const code = START + orders('return transition("waiting-for-bank");').replace(/orders.state\("ship".*/u, "");
    expect(run({ "app.ts": code }, "/").code).toBe(1);
    expect(run({}, "/", "--external", "waiting-for-bank", "--external=more")).toMatchObject({ code: 0, complaints: "" });
  });

  it("explains itself, and says what is wrong with an option", () => {
    expect(run({}, "--help")).toMatchObject({ code: 0, complaints: "", out: expect.stringContaining("exit code:") as string });
    expect(run({}, "--nonsense")).toMatchObject({ code: 2, out: "", complaints: expect.stringContaining("nonsense") as string });
    expect(run({}, "--external")).toMatchObject({ code: 2, out: "", complaints: expect.stringContaining("external") as string });
  });

  it("names each path that is missing and each file that is no code", () => {
    const { code, complaints, out } = run({ "a.ts": "const = 1;\n", "b.ts": "\n\nfunction (\n" }, "/a.ts", "/b.ts", "/missing");
    expect([code, out]).toEqual([2, ""]);
    expect(complaints.split("\n").map((line) => line.replace(/: .*\((\d+):\d+\)$/u, ": $1"))).toEqual([
      "a.ts: 1", "b.ts: 3", "missing: no such file or folder", ""
    ]);
  });

  it("says when there is no workflow", () => {
    expect(run({ "app.ts": "export {};\n", "b.js": "" }, "/")).toMatchObject({
      code: 0, out: "no workflow found in 2 files: nothing was checked\n"
    });
  });

  it("skips code of others, and reads a file once", () => {
    const bad = START + orders(typo);
    const files = Object.fromEntries(["node_modules/x/a.js", "dist/a.js", ".cache/a.ts", "types.d.ts"].map((name) => [name, bad]));
    const { code, out } = run({ ...files, "src/app.ts": START + orders('return transition("ship");') }, "/", "/src/app.ts", "/src");
    expect([code, out.split("\n").at(-2)]).toEqual([
      0, "1 workflow, 0 errors, 0 warnings, 0 recommendations, 0 suppressed, 0 not checked"
    ]);
  });

  it("reads JavaScript, JSX and code for CommonJS", () => {
    const required = START.replace(/import (.*) from (.*);\n/u, "const $1 = require($2);\n").replace("await ", "");
    const files = {
      "a.cjs": required + orders(typo),
      "b.jsx": `${START}const page = <b>{1}</b>;\n${orders(typo)}`,
      "c.tsx": `${START}const page = <T,>(of: T) => <b>{of}</b>;\n${orders(typo)}`
    };
    expect(run(files, "/").out).toContain("3 workflows, 3 errors");
  });

  it("never runs the code", () => {
    const { code } = run({ "app.ts": `${START}process.exit(7); throw new Error();\n${orders('return transition("ship");')}` }, "/");
    expect(code).toBe(0);
  });

  it.each(["value = value.foo();", "value = value!; value.foo();", "value = await value; value.foo();", "value = (value as typeof value).foo;", "const one = two; const two = one;", "const list = [list]; list.push(list);"])(
    "ends when names lead in a circle: %s",
    (circle) => {
      const body = `let value = ctx.payload as { foo(): never }; ${circle} return transition("ship", { payload: value });`;
      expect(run({ "app.ts": START + orders(body) }, "/")).toMatchObject({ code: 0, complaints: "" });
    }
  );

  it("does not take code that is nested too deeply for a mistake in it", () => {
    const terms = (count: number): string => `console.log(${new Array(count).fill("ctx.id").join(" + ")}); return transition("ship");`;
    expect(run({ "app.ts": START + orders(terms(400)) }, "/")).toMatchObject({ code: 0, complaints: "" });
    const { code, complaints, out } = run({ "deep.ts": START + orders(terms(60_000)) }, "/deep.ts");
    expect([code, out]).toEqual([2, ""]);
    expect(complaints).toContain("nested too deeply");
  });
});

describe("our own code", { timeout: 60_000 }, () => {
  it("finds nothing in the examples", () => {
    const names = readdirSync(join(repositoryRoot, "examples")).filter((name) => name.endsWith(".ts"));
    const { found, report } = checkFiles(Object.fromEntries(names.map((name) => [
      name, readFileSync(join(repositoryRoot, "examples", name), "utf8").replaceAll('"../src/index.js"', '"@ferricstore/ferricstore"')
    ])));
    expect(found).toEqual([]);
    expect(report.views.length).toBeGreaterThan(5);
  });

  const guides = Map.groupBy(
    collectExamples(repositoryRoot).filter(({ file }) => file.endsWith(".md") && file !== "docs/check.md"), ({ file }) => file
  );
  /** Short examples that leave out the handlers which come later. */
  const shortened = new Map([
    ["docs/children.md", ["translating to bind", "translating to clean-up"]],
    ["docs/workflows.md", ["charge to send-receipt"]]
  ]);

  it.each([...guides.keys()])("finds no errors in %s", (guide) => {
    const { report } = checkFiles(Object.fromEntries((guides.get(guide) ?? []).map((example) => [
      `${example.file}-${String(example.line)}.ts`, complete(example)
    ])));
    const errors = report.diagnostics.filter(({ severity }) => severity === "error").map(({ message }) =>
      message.replace(/^"([^"]+)" goes to "([^"]+)", which has no handler.*/u, "$1 to $2"));
    expect(errors.sort()).toEqual(shortened.get(guide) ?? []);
  });

  it("reads the workflows of the guides", () => {
    expect([...guides.keys()].length).toBe(documentationPages(repositoryRoot).filter((path) =>
      basename(path) !== "check.md" && /^\s*```ts/mu.test(readFileSync(path, "utf8"))).length);
  });
});

describe("the guide", { timeout: 60_000 }, () => {
  const guide = join(repositoryRoot, "docs/check.md");
  const text = readFileSync(guide, "utf8");
  const examples = collectExamples(repositoryRoot).filter(({ file }) => file === "docs/check.md");
  /** Check an example as a file of its own, with the imports that it leaves out. */
  const checkExample = (example: DocumentationExample | undefined, change = (code: string): string => code): Checked => {
    if (example == null) throw new Error("the guide has no such example");
    return checkFiles({ "orders.ts": change(complete(example)) });
  };

  it("shows what the command prints", () => {
    const { report } = checkExample(examples.find(({ code }) => code.includes('"shipp"')));
    expect(report.diagnostics).toHaveLength(2);
    expect(text).toContain(`\`\`\`text\n${asText(report)}\n\`\`\``);
  });

  it("describes every rule", () => {
    const told = [...text.matchAll(/^\| (FLOW\d+) \|/gmu)].map(([, code]) => code);
    expect(told.sort()).toEqual([...CODES].sort());
  });

  it("has a recipe that is safe to run twice", () => {
    const recipe = examples.find(({ runnable }) => runnable);
    expect(checkExample(recipe).found).toEqual([]);
    // Its check is what makes it safe.
    const without = checkExample(recipe, (code) => code.replace("if (saved.changes === 1) ", ""));
    expect(without.found).toEqual(["FLOW103 recommendation pack"]);
  });

  it("has comments that keep the messages quiet", () => {
    for (const [comment, code] of [["external", "FLOW001"], ["ignore FLOW003", "FLOW003"]] as const) {
      const example = examples.find((each) => each.code.includes(`// flow: ${comment}`));
      expect(checkExample(example).found).toEqual([]);
      const told = checkExample(example, (text) => text.replace(/\/\/ flow:.*/gu, "")).report.diagnostics;
      expect(told.map((each) => each.code)).toEqual([code]);
    }
  });
});

/** Checks the code that a test writes, without a file or a command. */
import { readFiles, Modules } from "../src/check/files.js";
import { findFlows } from "../src/check/flows.js";
import { Project } from "../src/check/names.js";
import type { Diagnostic } from "../src/check/results.js";
import { check, type Report } from "../src/check/rules.js";
import { parseFile } from "../src/check/source.js";

export const PRELUDE = `
import {
  FerricStoreClient, WorkflowClient, complete, fail, release, retry, transition, waitForChildren
} from "@ferricstore/ferricstore";
const client = await FerricStoreClient.fromUrl("ferric://127.0.0.1:6388");
const flows = new WorkflowClient(client);
`;

/** What one run said. */
export class Checked {
  constructor(readonly report: Report) {}

  /** Each message as "FLOW001 error charge". */
  get found(): string[] {
    return this.report.diagnostics.map(({ code, severity, state }) => [code, severity, state].filter((part) => part != null).join(" "));
  }

  /** The one message there is. */
  get only(): Diagnostic {
    const [first, ...others] = this.report.diagnostics;
    if (first == null || others.length > 0) throw new Error(`not one message: ${this.found.join(", ")}`);
    return first;
  }

  /** Where each state leads: "ship | failed". */
  get goes(): Record<string, string> {
    return Object.fromEntries(this.report.views.flatMap(({ states }) => states.map(({ state, next, ends, reads }) => [
      state, [...new Set(next.map((step) => step.state)), ...ends, ...(reads ? [] : ["?"])].join(" | ")
    ])));
  }

  get unread(): string[] {
    return this.report.unread.map(({ what }) => what);
  }
}

/** Check files, by name. */
export function checkFiles(files: Readonly<Record<string, string>>, ...external: string[]): Checked {
  const parsed = Object.entries(files).map(([name, code]) => parseFile(`/shop/${name}`, name, code));
  return new Checked(check(findFlows(new Project(parsed, new Modules(parsed))), external));
}

/** Check a file that has the SDK and a `WorkflowClient` called `flows`. */
export function checkCode(code: string, ...external: string[]): Checked {
  return checkFiles({ "app.ts": PRELUDE + code }, ...external);
}

/** Check files on disk. */
export function checkPaths(...paths: string[]): Checked {
  const files = readFiles(paths);
  return new Checked(check(findFlows(new Project(files, new Modules(files)))));
}

/** A workflow whose first handler has this body, and whose second one completes. */
export function orders(body: string, more = ""): string {
  return `
    const orders = flows.workflow({ type: "order", initialState: "charge" });
    orders.state("charge", async (ctx) => {
      ${body}
    });
    orders.state("ship", async () => complete());
    ${more}
  `;
}

/** A workflow with one handler that does this and then completes. */
export function charge(body: string, before = ""): string {
  return `
    ${before}
    const orders = flows.workflow({ type: "order", initialState: "charge" });
    orders.state("charge", async (ctx) => {
      ${body}
      return complete();
    });
  `;
}

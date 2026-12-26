/**
 * What a second run of a handler would do twice: FLOW101, FLOW102 and FLOW103.
 *
 * A worker can die after it charged a card and before the Flow moved on, and the handler then runs
 * again. All of this is advice, because the code does not show what the other system does with a
 * second call.
 */
import { placeOf, type Place } from "./flows.js";
import type { Guards, Way } from "./guards.js";
import { Keys } from "./keys.js";
import type { Project } from "./names.js";
import type { CallMade } from "./reading.js";
import { Services, type Service } from "./services.js";
import { fileOf } from "./source.js";
import type { Statement } from "./sql.js";
import { isCall, type Node } from "./syntax.js";

const DIES = "if the worker dies after this and before the Flow moves on, the handler runs again";

/** What a message says: what is wrong, why that matters, and what to do. */
export interface Text {
  readonly message: string;
  readonly why: string;
  readonly fix: string;
}

/** One recommendation. */
export interface Advice extends Text {
  readonly code: string;
  readonly place: Place;
  readonly state: string;
}

type Problem =
  | { readonly code: "FLOW101"; readonly service: Service }
  | { readonly code: "FLOW102"; readonly changing: Node }
  | { readonly code: "FLOW103"; readonly statement: Statement };

/** A call that is not safe to repeat, with every state in which the handlers make it. */
interface Repeated {
  readonly problem: Problem;
  readonly made: CallMade;
  readonly states: Set<string>;
  inLoop: boolean;
}

/** What the graph of a workflow says about the keys that its handlers make. */
export interface WorkflowFacts {
  /** The order of the states in the code. */
  readonly order: (one: string, other: string) => number;
  readonly comesAgain: (state: string) => boolean;
  readonly hasPartitions: boolean;
}

/** Finds the calls of handlers that are not safe to repeat. */
export class Repeats {
  private readonly keys: Keys;
  private readonly services: Services;

  constructor(project: Project, private readonly guards: Guards) {
    this.keys = new Keys(project);
    this.services = new Services(project, this.keys);
  }

  /** Give one recommendation for each such call, however many states come there. */
  find(calls: Iterable<CallMade>, facts: WorkflowFacts): Advice[] {
    const found = new Map<Node, Map<string, Repeated>>();
    const told = new Map<Node, Node>();
    for (const made of calls) {
      const way = this.guards.way(made.made, made.root, made.way);
      for (const problem of this.problems(made, way, told)) {
        const here = found.get(made.made) ?? new Map<string, Repeated>();
        found.set(made.made, here);
        const each = here.get(problem.code) ?? { problem, made, states: new Set(), inLoop: false };
        here.set(problem.code, each);
        for (const state of made.states) each.states.add(state);
        each.inLoop ||= way.inLoop;
      }
    }
    const all = [...found.values()].flatMap((here) => [...here.values()]).filter(({ states }) => states.size > 0);
    return new Writer(facts, all).advice();
  }

  private *problems({ made, root, context }: CallMade, way: Way, told: Map<Node, Node>): Generator<Problem, void, undefined> {
    if (way.once) return;
    if (isCall(made)) {
      const changing = this.keys.whatChanges(made, context);
      if (changing != null && (told.get(changing) ?? made) === made) {
        told.set(changing, made); // The next call that gets this key says nothing new.
        yield { code: "FLOW102", changing };
      }
    }
    if (way.byEffect) return;
    const service = isCall(made) ? this.services.withoutAKey(made) : undefined;
    if (service != null) yield { code: "FLOW101", service };
    for (const statement of this.guards.sqlOf(made)) {
      const addsARow = statement.verb === "insert" && !statement.keepsOneRow;
      if (statement.change == null && !addsARow) continue;
      if (this.guards.isOnce(made, root, addsARow ? statement.table : undefined)) continue;
      yield { code: "FLOW103", statement };
      return;
    }
  }
}

/** Writes the advice. A key that does not fit the place would do harm of its own. */
class Writer {
  constructor(private readonly facts: WorkflowFacts, private readonly found: readonly Repeated[]) {}

  advice(): Advice[] {
    return this.found.map((each) => {
      const [state = "", ...others] = [...each.states].sort(this.facts.order);
      const { message, why, fix } = this.text(each, state);
      const also = others.length === 0 ? "" : ` (also in ${quoted(others)})`;
      return {
        code: each.problem.code, place: placeOf(each.made.made), state, message: `${message}${also}`, why,
        fix: [fix, ...this.notes(each, state)].join(". ")
      };
    });
  }

  private text({ problem, made }: Repeated, state: string): Text {
    const key = this.key(made, state);
    if (problem.code === "FLOW101") return this.call(made, state, problem.service);
    if (problem.code === "FLOW102") {
      return {
        message: `"${state}" makes an idempotency key with ${codeOf(problem.changing)}, which is another one on each run`,
        why: `${DIES} and sends another key, so the call counts as a new one`,
        fix: `make the key of what stays the same: ${key}`
      };
    }
    const { change, table } = problem.statement;
    if (change != null) {
      return {
        message: `"${state}" changes ${table} by an amount: ${change}`,
        why: `${DIES} and changes it once more`,
        fix: `in the same transaction, first INSERT the key ${key} into a table where it is unique, with ` +
          "ON CONFLICT DO NOTHING, and make the change only when that added a row"
      };
    }
    return {
      message: `can "${state}" add a second row to ${table}? This INSERT has no conflict clause`,
      why: `${DIES}: it adds the row again, or fails on every run when a unique constraint forbids that`,
      fix: `save the key ${key} with the row, in a column with a unique constraint, and add ON CONFLICT DO NOTHING`
    };
  }

  private call(made: CallMade, state: string, service: Service): Text {
    const name = isCall(made.made) ? `${codeOf(made.made.callee)}(...)` : codeOf(made.made);
    const key = this.key(made, state);
    const client = made.context != null && made.context.name == null ? "client" : `${made.context?.name ?? "ctx"}.client`;
    const reserve = `reserve it first with ${client}.effectReserve and idempotencyKey: ${key}, call only when its ` +
      "decision is \"reserved\", and confirm it with effectConfirm";
    const why = `${DIES} and ${service.again}`;
    if (service.takes == null) {
      return {
        message: `"${state}" calls ${name}, which takes no idempotency key`,
        why,
        fix: `${reserve}. When nobody knows whether the first one went out, you decide what is worse: twice or not at all`
      };
    }
    const pass = `pass ${service.takes.replace("KEY", () => key)}`;
    return {
      message: `"${state}" calls ${name} without an idempotency key`,
      why,
      fix: service.perhaps === true ? `when the service knows such a key, ${pass}. When it does not, ${reserve}` : pass
    };
  }

  private key({ context }: CallMade, state: string): string {
    const isTakenApart = context != null && context.name == null;
    const owner = isTakenApart ? "" : `${context?.name ?? "ctx"}.`;
    const partition = this.facts.hasPartitions ? `\${${owner}partitionKey}:` : "";
    return `\`${partition}\${${isTakenApart ? context.id ?? "id" : `${owner}id`}}:${state}\``;
  }

  /** What else the key has to say at this place. */
  private *notes(each: Repeated, state: string): Generator<string, void, undefined> {
    if (this.facts.comesAgain(state)) {
      yield `A Flow can come to "${state}" again: add the number of the round to the key, counted in a value of the ` +
        "Flow, or the next round is taken for a repeat";
    }
    if (each.inLoop) {
      yield "This runs in a loop: add what differs in each turn to the key, such as the id of the item, unless the " +
        "loop only tries again";
    }
    const calls = this.found.filter(({ problem, states }) => problem.code === "FLOW101" && states.has(state));
    if (each.problem.code === "FLOW101" && calls.length > 1) {
      yield "This state makes more than one such call: give each a key of its own";
    }
    if (each.states.size > 1) yield "More than one state comes here, and each state needs a key of its own";
    if (each.made.context == null) yield "Make the key in the handler and hand it to this function";
  }
}

function codeOf(node: Node): string {
  return fileOf(node).code(node);
}

/** Texts in quotes, with commas between them. */
export function quoted(texts: readonly string[]): string {
  return texts.map((text) => `"${text}"`).join(", ");
}

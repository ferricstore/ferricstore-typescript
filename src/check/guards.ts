/**
 * What keeps a line of code from doing its work twice, or lets it run many times.
 *
 * A handler that runs again is safe when it saved a key together with its change and looks at that
 * key first. This finds such code, so that it is not told to do what it does already.
 */
import type * as t from "@babel/types";
import type { Project } from "./names.js";
import { fileOf, type SourceFile } from "./source.js";
import { statementsOf, type Statement } from "./sql.js";
import {
  argumentOf, bare, isCall, isFunction, isMember, isName, methodOf, ownerOf, propertyOf, startOf, walk, type Call,
  type FunctionNode, type Node
} from "./syntax.js";

/** Code that runs something: a call, or a text with a function before it such as a `sql` text. */
export type Made = Call | t.TaggedTemplateExpression;

/** How a handler comes to a line, besides the state its Flow is in. */
export interface Way {
  /** Where the server keeps a note of the call: an effect. */
  readonly byEffect: boolean;
  /** In a function that `ctx.step` runs. What it returns is a value and no outcome. */
  readonly inStep: boolean;
  readonly inLoop: boolean;
  /** Only when a key that was saved before is new. */
  readonly once: boolean;
}

export const STRAIGHT: Way = { byEffect: false, inStep: false, inLoop: false, once: false };

/** Something that a function does with a table. `node` is the call that does it, or leads to it. */
interface Event {
  readonly does: "inserts" | "looks" | "saves";
  readonly table: string;
  readonly node: Made;
}

type Condition = t.ConditionalExpression | t.IfStatement | t.LogicalExpression;

const LOOPS = new Set<Node["type"]>([
  "DoWhileStatement", "ForInStatement", "ForOfStatement", "ForStatement", "WhileStatement"
]);
/** Methods that call the function they are given for each thing in a list. */
const FOR_EACH = new Set(["every", "filter", "flatMap", "forEach", "map", "reduce", "some"]);
const LEAVES = new Set<Node["type"]>(["BreakStatement", "ContinueStatement", "ReturnStatement", "ThrowStatement"]);
/** Methods of database libraries that take SQL. */
const RUNS_SQL = new Set([
  "$executeRawUnsafe", "$queryRawUnsafe", "any", "batch", "exec", "execute", "many", "manyOrNone", "none", "one",
  "oneOrNone", "query", "raw", "unsafe"
]);
/** Methods of a statement that was prepared, or of a database that takes the text itself. */
const RUNS_PREPARED = new Set(["all", "get", "iterate", "run"]);
/** Functions before a text that is SQL, with its values kept apart. */
const SQL_TEXT = /^(?:sql|SQL|\$executeRaw|\$queryRaw|\$executeRawTyped)$/u;
const DUPLICATE = /23505|alreadyexists|dup_entry|duplicate|p2002|sqlite_constraint|unique/iu;
/** How many functions that call each other are followed. */
const MAX_STEPS = 20;

/** The conditions of a function. It is read once, because every call in it asks for them. */
class Body {
  readonly keepsANote: boolean;
  private readonly conditions: [node: Condition, words: ReadonlySet<string>, parts: ReadonlySet<Node>][] = [];
  private readonly assigned: [names: readonly string[], words: ReadonlySet<string>, parts: ReadonlySet<Node>][] = [];

  constructor(root: Node) {
    let keepsANote = false;
    for (const node of walk(root)) {
      if (node.type === "IfStatement" || node.type === "ConditionalExpression") {
        this.conditions.push([node, ...wordsOf(node.test)]);
      } else if (node.type === "LogicalExpression" && node.operator !== "??") {
        this.conditions.push([node, ...wordsOf(node.left)]);
      } else if (node.type === "VariableDeclarator" && node.init != null) {
        this.assigned.push([namesIn(node.id), ...wordsOf(node.init)]);
      } else if (node.type === "AssignmentExpression") {
        this.assigned.push([namesIn(node.left), ...wordsOf(node.right)]);
      } else if (isMember(node) && propertyOf(node) === "effectReserve") {
        keepsANote = true;
      }
    }
    this.keepsANote = keepsANote;
  }

  /** The conditions on what a statement answered, or on something made of it. */
  conditionsAbout(call: Node): Condition[] {
    const names = new Set<string>();
    const isAbout = (words: ReadonlySet<string>, parts: ReadonlySet<Node>): boolean => (
      parts.has(call) || [...names].some((name) => words.has(name))
    );
    for (let size = -1; size < names.size;) {
      size = names.size;
      for (const [given, words, parts] of this.assigned) {
        if (isAbout(words, parts)) for (const name of given) names.add(name);
      }
    }
    return this.conditions.filter(([, words, parts]) => isAbout(words, parts)).map(([node]) => node);
  }
}

/** What an expression speaks of: its names, and its parts. */
function wordsOf(node: Node): [words: ReadonlySet<string>, parts: ReadonlySet<Node>] {
  const parts = new Set(walk(node));
  const words = [...parts].filter((part) => isName(part)).map(({ name }) => name);
  return [new Set(words), parts];
}

function namesIn(target: Node): string[] {
  return [...walk(target)].filter((part) => isName(part)).map(({ name }) => name);
}

/** Reads the code around a call. Every answer is kept, because many calls ask for it. */
export class Guards {
  private readonly statements = new Map<Node, readonly Statement[]>();
  private readonly events = new Map<Node, readonly Event[]>();
  private readonly bodies = new Map<Node, Body>();

  constructor(private readonly project: Project) {}

  /** The way to a place in a function, when the function was reached like `before`. */
  way(node: Node, root: FunctionNode, before: Way): Way {
    return {
      byEffect: before.byEffect || this.body(root).keepsANote,
      inStep: before.inStep,
      inLoop: before.inLoop || isInALoop(node, root),
      once: before.once || this.isOnce(node, root)
    };
  }

  /** The SQL that a call runs, when its text is in the code. */
  sqlOf(made: Made): readonly Statement[] {
    let known = this.statements.get(made);
    if (known == null) {
      known = this.textsOf(made).flatMap(statementsOf);
      this.statements.set(made, known);
    }
    return known;
  }

  private textsOf(made: Made): readonly string[] {
    if (made.type === "TaggedTemplateExpression") {
      const tag = bare(made.tag);
      const name = isMember(tag) ? propertyOf(tag) : isName(tag) ? tag.name : "";
      if (!SQL_TEXT.test(name ?? "")) return [];
      return [made.quasi.quasis.map(({ value }) => value.cooked ?? value.raw).join(" ? ")];
    }
    const name = methodOf(made) ?? "";
    if (RUNS_PREPARED.has(name)) {
      const owner = ownerOf(made);
      const prepared = owner == null ? undefined : this.project.code(owner);
      if (isCall(prepared) && methodOf(prepared) === "prepare") return this.texts(argumentOf(prepared, 0));
    }
    return RUNS_SQL.has(name) || RUNS_PREPARED.has(name) ? this.texts(argumentOf(made, 0)) : [];
  }

  /** The texts of `"UPDATE ..."` and of `{ text: "UPDATE ...", values }`. */
  private texts(node: Node | undefined): readonly string[] {
    const names = this.project.names(node);
    if (names != null || node == null) return names?.values ?? [];
    const table = this.project.table(node).entries.find(({ name }) => name === "text" || name === "sql");
    return this.project.names(table?.value)?.values ?? [];
  }

  // Whether something runs only once

  /**
   * Whether this runs only when a key is new, or a row is not there yet. `inserts` is the table that
   * the call at this place adds a row to.
   */
  isOnce(node: Node, root: FunctionNode, inserts?: string): boolean {
    const place = new Reached(node, fileOf(node), root);
    const events = this.eventsIn(root);
    const added = new Set(events.filter(({ does }) => does !== "looks").map(({ table }) => table));
    if (inserts != null) added.add(inserts);
    return events.some((event) => {
      if (event.does === "inserts") return place.isAfterANewRow(event.node);
      const isGuard = event.node !== node && (event.does === "saves" || added.has(event.table));
      return isGuard && this.body(root).conditionsAbout(event.node).some((condition) => place.dependsOn(condition));
    });
  }

  private body(root: Node): Body {
    let body = this.bodies.get(root);
    if (body == null) this.bodies.set(root, body = new Body(root));
    return body;
  }

  /** What a function does with tables, also through functions of your own. */
  private eventsIn(root: FunctionNode, steps = 0): readonly Event[] {
    const known = this.events.get(root);
    if (known != null) return known;
    this.events.set(root, []); // The answer while it is looked for: it may call itself.
    const found = new Map<string, Event>();
    const add = (event: Event): void => {
      found.set(`${event.does} ${event.table} ${startOf(event.node)}`, event);
    };
    for (const node of walk(root)) {
      if (!isCall(node) && node.type !== "TaggedTemplateExpression") continue;
      for (const statement of this.sqlOf(node)) {
        if (statement.verb === "select") add({ does: "looks", table: statement.table, node });
        else if (statement.verb === "insert") {
          add({ does: statement.savesAKey ? "saves" : "inserts", table: statement.table, node });
        }
      }
      const called = isCall(node) && steps < MAX_STEPS ? this.project.function(node.callee) : undefined;
      if (called != null && isCall(node)) {
        for (const event of this.eventsIn(called, steps + 1)) add({ ...event, node });
      }
    }
    const events = [...found.values()];
    this.events.set(root, events);
    return events;
  }
}

/** Whether a function runs this line many times, also through `items.map(async (item) => ...)`. */
function isInALoop(node: Node, root: Node): boolean {
  let inside = node;
  for (const parent of fileOf(node).around(node)) {
    if (LOOPS.has(parent.type) && "body" in parent && parent.body === inside) return true;
    if (isCall(parent) && isFunction(inside) && FOR_EACH.has(methodOf(parent) ?? "")) return true;
    if (parent === root) return false;
    inside = parent;
  }
  return false;
}

/** A place in a function, and what decides whether it is reached. */
class Reached {
  /** The place and all that it is in. */
  private readonly around: ReadonlySet<Node>;

  constructor(private readonly node: Node, private readonly file: SourceFile, root: Node) {
    const around = new Set([node]);
    for (const parent of file.around(node)) {
      around.add(parent);
      if (parent === root) break;
    }
    this.around = around;
  }

  /** Whether the place is on one side of a condition, or after one that leaves. */
  dependsOn(condition: Condition): boolean {
    const test = condition.type === "LogicalExpression" ? condition.left : condition.test;
    if (this.around.has(condition)) return !this.around.has(test);
    if (condition.type !== "IfStatement") return false;
    return (leaves(condition.consequent) || leaves(condition.alternate)) && this.comesAfter(condition);
  }

  /** Whether a later statement of the same block leads to the place. */
  private comesAfter(first: Node): boolean {
    const block = this.statementsAround(first);
    return this.isIn(block.slice(block.indexOf(first) + 1));
  }

  private statementsAround(node: Node): readonly Node[] {
    const parent = this.file.parent(node);
    if (parent?.type === "SwitchCase") return parent.consequent;
    return parent != null && "body" in parent && Array.isArray(parent.body) ? parent.body : [];
  }

  private isIn(parts: readonly Node[]): boolean {
    return parts.some((part) => this.around.has(part));
  }

  /** Whether a row that is there already is an error, which is caught before the place. */
  isAfterANewRow(insert: Node): boolean {
    let inside = insert;
    for (const parent of this.file.around(insert)) {
      if (parent.type === "TryStatement" && inside === parent.block && this.needsTheRow(parent, insert)) return true;
      inside = parent;
    }
    return false;
  }

  private needsTheRow(attempt: t.TryStatement, insert: Node): boolean {
    const { block, handler } = attempt;
    if (handler == null || !DUPLICATE.test(this.file.code(handler))) return false;
    if (insert === this.node) return true; // Its own error is looked at.
    const first = block.body.findIndex((statement) => [...walk(statement)].includes(insert));
    return this.isIn(block.body.slice(first)) || (leaves(handler.body) && this.comesAfter(attempt));
  }
}

/** Whether code after this is not reached. */
function leaves(node: Node | null | undefined): boolean {
  if (node?.type === "BlockStatement") return leaves(node.body.at(-1));
  return node != null && LEAVES.has(node.type);
}

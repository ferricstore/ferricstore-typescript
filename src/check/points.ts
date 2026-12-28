/** Where a handler can be: the states its Flow may be in, and the outcomes that its variables hold. */
import type { Names } from "./names.js";
import { startOf, type Node } from "./syntax.js";

/** What an expression in a handler is: an outcome, or a plain value. */
export interface Outcome {
  readonly id: number;
  /**
   * `plain` is any other value, and `applied` what `ctx.step` and `ctx.advance` return. `unread` is
   * what code made of an outcome, and `unknown` what code gives that is not among the files.
   */
  readonly kind:
    "applied" | "children" | "completed" | "failed" | "plain" | "release" | "retry" | "transition" | "unknown" | "unread";
  readonly node?: Node;
  readonly targets?: Names | undefined;
  /** Where a parent goes after its children. */
  readonly after?: readonly (Names | undefined)[];
  /** Whether it says when the next handler runs. */
  readonly waits?: boolean;
}

export type Values = readonly Outcome[];

const known = new Map<string, Outcome>();
const numbers = new WeakMap<Node, number>();
let nodes = 0;

/** A number that tells a node from others. */
export function numberOf(node: Node): number {
  let number = numbers.get(node);
  if (number == null) numbers.set(node, number = nodes++);
  return number;
}

/** The same outcome each time that the same code makes it, so that they can be compared. */
export function outcomeOf(outcome: Omit<Outcome, "id">): Outcome {
  const { kind, node, targets, after, waits } = outcome;
  const key = JSON.stringify([kind, node == null ? -1 : numberOf(node), targets, after, waits]);
  let found = known.get(key);
  if (found == null) known.set(key, found = { ...outcome, id: known.size });
  return found;
}

export const PLAIN: Values = [outcomeOf({ kind: "plain" })];

/** Several sets of outcomes as one. */
export function union(...sets: readonly Values[]): Values {
  return [...new Set(sets.flat())].sort((one, other) => one.id - other.id);
}

/** The outcomes among some values. What may be one, or not, is taken for a value. */
export function outcomesIn(values: Values): Values {
  return values.filter(({ kind }) => kind !== "plain" && kind !== "unknown");
}

/** All but plain values. */
export function notPlain(values: Values): Values {
  return values.filter(({ kind }) => kind !== "plain");
}

/** What nobody can tell, if something in some values is that. */
export function unclear(values: Values): Values {
  return values.filter(({ kind }) => kind === "unknown" || kind === "unread");
}

/** Whether `transition`, `complete` or another one made this. */
export function isMade(outcome: Outcome): boolean {
  return !["applied", "plain", "unknown", "unread"].includes(outcome.kind);
}

export function byPlace(one: Outcome, other: Outcome): number {
  return (one.node == null ? 0 : startOf(one.node)) - (other.node == null ? 0 : startOf(other.node));
}

// States

/** The server moves this Flow now, or has ended it. */
export const PARKED = "\u0000parked";
/** Nobody can tell where the Flow is. */
export const SOMEWHERE = "\u0000somewhere";
/** Marks a state that the handler moved its Flow to, while it goes on. */
const HELD = "\u0001";

export const held = (state: string): string => `${HELD}${state}`;
export const isHeld = (state: string): boolean => state.startsWith(HELD);
export const nameOfState = (state: string): string => (isHeld(state) ? state.slice(HELD.length) : state);
export const isKnown = (state: string): boolean => state !== PARKED && state !== SOMEWHERE;

/** The names of the states among some, without those that say nothing. */
export function namesOf(states: readonly string[]): string[] {
  return [...new Set(states.filter(isKnown).map(nameOfState))].sort();
}

/** The states the Flow may be in at a line, and what variables hold there. */
export class Point {
  readonly states: readonly string[];
  /** Tells it from other points. */
  readonly key: string;

  constructor(states: Iterable<string>, readonly values: ReadonlyMap<string, Values> = new Map()) {
    this.states = [...new Set(states)].sort();
    const parts = [...values].map(([name, outcomes]) => `${name}=${outcomes.map(({ id }) => id).join(",")}`);
    this.key = `${this.states.join("|")};${parts.sort().join(";")}`;
  }

  moved(states: Iterable<string>): Point {
    return new Point(states, this.values);
  }

  /** The same, but the variables of these scopes are as they are in `other`, or not there at all. */
  exchange(scopes: ReadonlySet<string>, other?: Point): Point {
    const isTheirs = ([name]: [string, Values]): boolean => scopes.has(name.slice(0, name.indexOf(".")));
    const kept = [...this.values].filter((each) => !isTheirs(each));
    return new Point(this.states, new Map([...kept, ...[...other?.values ?? []].filter(isTheirs)]));
  }

  with(name: string, values: Values): Point {
    return new Point(this.states, new Map(this.values).set(name, values));
  }
}

/** Where the code can be when several ways come together. `undefined` when none does. */
export function join(points: readonly (Point | undefined)[]): Point | undefined {
  const reached = points.filter((point) => point != null);
  const [first] = reached;
  if (first == null || reached.every(({ key }) => key === first.key)) return first;
  const values = new Map<string, Values>();
  for (const point of reached) {
    for (const [name, outcomes] of point.values) values.set(name, union(values.get(name) ?? [], outcomes));
  }
  return new Point(reached.flatMap(({ states }) => states), values);
}

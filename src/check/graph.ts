/** The states of a workflow, the ways between them, and what other code says about them. */
import type { Begin, Flows, Mention, Start, Workflow } from "./flows.js";
import type { Names } from "./names.js";
import { isMarkedExternal } from "./results.js";
import type { Edge, Reading } from "./reading.js";
import type { SourceFile } from "./source.js";
import { walk, type Node } from "./syntax.js";

/** The states that only the server puts a Flow in, and what a handler writes in place of them. */
export const END_STATES: ReadonlyMap<string, string> = new Map([
  ["completed", "return complete()"],
  ["failed", "return fail({ error })"],
  ["cancelled", "return fail({ error }), or cancel the Flow from outside its handler"]
]);
export const RESERVED: ReadonlyMap<string, string> = new Map([
  ...END_STATES, ["running", "a state of your own: the server calls a Flow running while a worker holds it"]
]);
const ENDS = ["completed", "failed", "retry", "release"];

/** What the graph says about one state. */
export interface Known {
  readonly next: readonly Edge[];
  readonly ends: readonly string[];
  readonly mayEnd: boolean;
  /** False when the Flow may leave the state by ways that cannot be read. */
  readonly isWhole: boolean;
}

/** Everything that is known about one workflow. */
export class Graph {
  readonly own: Reading;
  readonly handled: ReadonlySet<string>;
  readonly edges: readonly Edge[];
  readonly external: ReadonlySet<string>;
  /** Told once by itself, and not again for every state that then has no way to it. */
  firstIsMissing = false;
  /** The workflow, and others of the same type: another program may handle other states of it. */
  readonly family: readonly Workflow[];
  /** The workflows of this type without handlers, and the calls that start Flows of it by themselves. */
  readonly starters: readonly Workflow[];
  readonly begins: readonly Begin[];
  private readonly readings: readonly Reading[];
  private readonly from = new Map<string, Edge[]>();
  private readonly known = new Map<string, Known>();

  constructor(
    readonly flows: Flows, readonly flow: Workflow, readings: ReadonlyMap<Workflow, Reading>, external: readonly string[]
  ) {
    const mates = flows.workflows.filter((mate) => mate !== flow && flow.type != null && mate.type === flow.type);
    this.family = [flow, ...mates];
    this.readings = this.family.map((each) => readings.get(each)).filter((reading) => reading != null);
    const [own] = this.readings;
    if (own == null) throw new Error("this workflow was not read");
    this.own = own;
    this.starters = flows.starters.filter(({ type }) => type != null && type === flow.type);
    this.begins = flows.begins.filter(({ type, workflow }) => (
      workflow == null ? type != null && type === flow.type : [...this.family, ...this.starters].includes(workflow)
    ));
    this.handled = new Set(this.family.flatMap(({ handlers }) => [...handlers.keys()]));
    this.edges = this.allEdges();
    for (const edge of this.edges) {
      const known = this.from.get(edge.source);
      if (known == null) this.from.set(edge.source, [edge]);
      else known.push(edge);
    }
    this.external = new Set([
      ...external, ...this.edges.filter(({ place }) => isMarkedExternal(place)).map(({ target }) => target),
      ...[flow, ...this.starters].flatMap(({ first, place }) => (isMarkedExternal(place) ? first?.values ?? [] : [])),
      ...this.begins.flatMap(({ states, place }) => (isMarkedExternal(place) ? states.values : []))
    ]);
  }

  private allEdges(): Edge[] {
    const edges = this.readings.flatMap((reading) => reading.edges);
    for (const { handlers } of this.family) {
      for (const { state, place, retryPolicy } of handlers.values()) {
        const target = retryPolicy == null ? undefined : this.afterRetries(retryPolicy);
        if (target != null) edges.push({ source: state, target, by: "retries", place, sure: true, waits: false });
      }
    }
    for (const { leaves, enters, place } of this.flows.signals) {
      for (const source of leaves?.values ?? []) {
        for (const target of enters?.values ?? []) {
          edges.push({ source, target, by: "signal", place, sure: enters?.sure === true, waits: false });
        }
      }
    }
    return edges;
  }

  /** The state of your own that a Flow goes to when its last try failed. */
  private afterRetries(policy: NonNullable<Parameters<Flows["project"]["table"]>[0]>): string | undefined {
    const { project } = this.flows;
    const entry = project.table(policy).entries.findLast(({ name }) => name === "exhaustedTo");
    const state = project.text(entry?.value);
    return state == null || RESERVED.has(state) ? undefined : state;
  }

  /** What is known about a state. */
  about(state: string): Known {
    let known = this.known.get(state);
    if (known == null) this.known.set(state, known = this.read(state));
    return known;
  }

  private read(state: string): Known {
    const next = this.from.get(state) ?? [];
    const ends = ENDS.filter((end) => this.readings.some((reading) => reading.ends.get(state)?.has(end)));
    const isUnread = this.readings.some(({ byHand, computed, unread }) => (
      byHand.has(state) || [...computed, ...unread].some((at) => at.state === state)
    ));
    const raises = this.readings.some((reading) => reading.raises.has(state));
    // A state without a handler is left by what can be read, or by something else.
    const isWaiting = !this.handled.has(state) && !RESERVED.has(state);
    return {
      next, ends,
      mayEnd: ends.length > 0 || raises || isUnread || isWaiting || RESERVED.has(state),
      isWhole: !isUnread && (!isWaiting || next.length > 0)
    };
  }

  /** Every state that a Flow can come to from these. */
  reach(start: Iterable<string>, more: readonly Pick<Edge, "source" | "target">[] = []): Set<string> {
    const reached = new Set(start);
    // What is added to a set while it is read is read too.
    for (const state of reached) {
      for (const { target } of this.about(state).next) reached.add(target);
      for (const { source, target } of more) if (source === state) reached.add(target);
    }
    return reached;
  }

  /** Whether a Flow can leave a state and come back to it. */
  comesAgain(state: string): boolean {
    // A step that is stored moves the Flow on. It does not run once more from there.
    const ways = this.about(state).next.filter(({ by, target }) => by !== "step" || target !== state);
    return this.reach(ways.map(({ target }) => target)).has(state);
  }

  /** Orders states as their handlers are in the code. */
  readonly byLine = (one: string, other: string): number => {
    const [first, second] = [one, other].map((state) => this.flow.handlers.get(state)?.place.line ?? Infinity);
    if (first === second) return one < other ? -1 : Number(one > other);
    return (first ?? 0) < (second ?? 0) ? -1 : 1;
  };

  // What other code says

  /** Whether nothing in the files handles a state, or moves Flows out of it. */
  needsAHandler(state: string): boolean {
    const names = (states: Names | undefined): boolean => states?.values.includes(state) === true;
    return !(
      this.handled.has(state) || this.external.has(state) ||
      this.flows.signals.some(({ leaves }) => names(leaves)) ||
      this.aboutThis(this.flows.claimed).some(({ states }) => names(states)) ||
      this.flows.workflows.some(({ isMadeHere, handlers }) => !isMadeHere && handlers.has(state))
    );
  }

  /**
   * What other code says about Flows of this type. A call with a type and a state that both cannot
   * be read counts only in the same file. Elsewhere it would make every workflow doubtful, and it is
   * nearly always about something else.
   */
  private aboutThis(mentions: readonly Mention[]): Mention[] {
    return mentions.filter(({ type, states, file }) => {
      const isAny = type == null || this.flow.type == null;
      return type === this.flow.type || (isAny && (states != null || file === this.flow.place.file));
    });
  }

  /** Whether a handler or a signal for a state that is not found is really not there. */
  isAllRead(state: string, places: readonly { readonly node: Node }[] = []): boolean {
    if (this.family.some(({ unread }) => unread.length > 0)) return false;
    const doubts: [file: SourceFile, isAboutThis: boolean][] = [];
    for (const { leaves, place, workflow } of this.flows.signals) {
      if (leaves == null) doubts.push([place.file, workflow === this.flow]);
    }
    for (const { states, type, file } of this.aboutThis(this.flows.claimed)) {
      if (states == null) doubts.push([file, type != null]);
    }
    for (const { isMadeHere, handlers, place } of this.flows.workflows) {
      if (!isMadeHere && handlers.size === 0) doubts.push([place.file, false]);
    }
    // Code elsewhere that takes any state is about this one only when something names it.
    const isNamed = doubts.length > 0 && this.isNamedElsewhere(state, places);
    return !doubts.some(([file, isAboutThis]) => isNamed || isAboutThis || file === this.flow.place.file);
  }

  private isNamedElsewhere(state: string, places: readonly { readonly node: Node }[]): boolean {
    const here = new Set([this.flow.place, ...places].flatMap(({ node }) => [...walk(node)]));
    return this.flows.project.mentions(state).some((node) => !here.has(node));
  }

  /** The calls that start Flows of this type. */
  starts(): Start[] {
    const { flow } = this;
    return this.flows.starts.filter(({ workflow, type }) => (
      workflow == null ? type != null && type === flow.type : workflow === flow || this.starters.includes(workflow)
    ));
  }

  /**
   * Whether a Flow may start in the first state of a workflow. It does not when each start names a
   * state: `orders.start("order-1", { state: "charge" })`.
   */
  usesFirst(flow: Workflow): boolean {
    const starts = this.starts();
    const own = starts.filter(({ workflow }) => workflow === flow);
    if (this.starters.includes(flow)) return own.length === 0 ? flow.firstIsGiven : own.some(({ namesAState }) => !namesAState);
    const mine = starts.filter(({ workflow }) => workflow == null || workflow === flow);
    // Without one of its own, another program starts them.
    return mine.length === 0 ? starts.length === 0 : mine.some(({ namesAState }) => !namesAState);
  }

  /** The state without a handler that Flows of a workflow start in, if there is one. */
  missingFirst(flow: Workflow): string | undefined {
    return flow.isMadeHere && this.usesFirst(flow) ? flow.first?.values.find((state) => this.needsAHandler(state)) : undefined;
  }

  /** The state with a handler that Flows start in, as far as anybody can tell. */
  begin(): string {
    const firsts = [...this.starters, this.flow].flatMap(({ first }) => first?.values ?? []);
    return firsts.find((state) => this.handled.has(state)) ?? this.firstHandler();
  }

  firstHandler(): string {
    return this.family.flatMap(({ handlers }) => [...handlers.keys()])[0] ?? "";
  }

  /** The states a Flow can start in, or be put in. `undefined` when not all can be read. */
  private entries(): Set<string> | undefined {
    if (this.flow.unread.length > 0 || this.firstIsMissing) return undefined;
    const entries = new Set<string>();
    for (const flow of [this.flow, ...this.starters]) {
      if (flow.first == null) return undefined;
      // A worker may leave out where Flows start: another program starts them.
      const isUsed = this.usesFirst(flow);
      for (const state of flow.first.values) if (isUsed || !this.needsAHandler(state)) entries.add(state);
    }
    const sources = new Set([...this.handled, ...this.edges.map(({ target }) => target), ...entries]);
    for (const { states } of this.aboutThis(this.flows.entered)) {
      if (states == null) return undefined;
      for (const state of states.values) if (sources.has(state)) entries.add(state);
    }
    for (const { leaves, enters } of this.flows.signals) {
      if (leaves == null || enters == null) return undefined;
      if (!leaves.values.some((state) => sources.has(state))) for (const state of enters.values) entries.add(state);
    }
    return entries;
  }

  /** The states with a handler that no Flow comes to, or `undefined` when nobody can say. */
  unreached(more: readonly Pick<Edge, "source" | "target">[] = []): Set<string> | undefined {
    const entries = this.entries();
    const reached = entries == null ? undefined : this.reach(entries, more);
    if (reached == null || ![...reached].every((state) => this.about(state).isWhole)) return undefined;
    return new Set([...this.flow.handlers.keys()].filter((state) => !reached.has(state)));
  }
}

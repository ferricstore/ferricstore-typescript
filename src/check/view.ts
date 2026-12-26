/** The overview of a workflow: every state, and what follows it. */
import { RESERVED, type Graph } from "./graph.js";

/** A way on from a state. */
export interface Step {
  readonly state: string;
  readonly by: string;
}

/** A state in the overview. */
export interface StateView {
  readonly state: string;
  readonly line: number | null;
  readonly next: readonly Step[];
  readonly ends: readonly string[];
  readonly reads: boolean;
  /** `null` when nobody can say that. */
  readonly reached: boolean | null;
  readonly note: string;
}

/** A workflow in the overview. */
export interface WorkflowView {
  readonly workflow: string;
  readonly file: string;
  readonly line: number;
  readonly initial_state: string | null;
  readonly complete: boolean;
  readonly states: readonly StateView[];
}

/** Describe a workflow. */
export function viewOf(graph: Graph): WorkflowView {
  const { name, place, first, handlers, unread } = graph.flow;
  const initial = first?.values[0];
  const unreached = graph.unreached();
  const start = initial != null && handlers.has(initial) ? [initial] : [];
  const states = new Set<string>();
  for (const state of [...start, ...[...handlers.keys()].sort(graph.byLine)]) visit(graph, state, states);
  return {
    workflow: name, file: place.file.label, line: place.line, initial_state: initial ?? null,
    complete: unread.length === 0, states: [...states].map((state) => stateView(graph, state, unreached))
  };
}

function visit(graph: Graph, start: string, states: Set<string>): void {
  const waiting = [start];
  for (let state = waiting.pop(); state != null; state = waiting.pop()) {
    if (states.has(state) || RESERVED.has(state)) continue;
    states.add(state);
    waiting.push(...graph.about(state).next.map(({ target }) => target).reverse());
  }
}

function stateView(graph: Graph, state: string, unreached: ReadonlySet<string> | undefined): StateView {
  const { next, ends } = graph.about(state);
  const { computed, unread } = graph.own;
  const steps = new Map(next.map(({ target, by }) => [`${by} ${target}`, { state: target, by }]));
  return {
    state, line: graph.flow.handlers.get(state)?.place.line ?? null, next: [...steps.values()], ends,
    reads: ![...computed, ...unread].some((at) => at.state === state),
    reached: unreached == null ? null : !unreached.has(state),
    note: graph.handled.has(state) ? "" : whyNoHandler(graph, state)
  };
}

function whyNoHandler(graph: Graph, state: string): string {
  const ways = new Set(graph.about(state).next.map(({ by }) => by));
  if (ways.has("children")) return "waits for its children";
  if (ways.has("signal")) return "a signal moves it on";
  return graph.external.has(state) ? "external" : "nothing here moves it on";
}

/** What the handlers of a workflow do. */
import type { Place } from "./flows.js";
import type { Made, Way } from "./guards.js";
import type { Outcome } from "./points.js";
import type { FunctionNode, Node } from "./syntax.js";

/** A way from one state to another, and the code that opens it. */
export interface Edge {
  readonly source: string;
  readonly target: string;
  readonly by: "children" | "retries" | "signal" | "step" | "transition" | "wait";
  readonly place: Place;
  readonly sure: boolean;
  readonly waits: boolean;
}

/** A piece of code, and the state in which the Flow comes there. */
export interface At {
  readonly state: string;
  readonly place: Place;
}

/** An outcome that nothing returns. It is not sure when the function returns another one. */
export interface Dropped extends At {
  readonly outcome: Outcome;
  readonly sure: boolean;
}

/** What a handler calls its context, or the id in it. */
export interface Context {
  readonly name?: string;
  readonly id?: string;
}

/** A call that a handler makes, and what is known of the way there. */
export interface CallMade {
  readonly made: Made;
  /** The function it is in, with all that is made in that. */
  readonly root: FunctionNode;
  /** `undefined` where the function does not have the context. */
  readonly context: Context | undefined;
  readonly way: Way;
  readonly states: Set<string>;
}

export class Reading {
  readonly edges: Edge[] = [];
  readonly ends = new Map<string, Set<string>>();
  /** States whose handler throws. */
  readonly raises = new Set<string>();
  /** States where other code may move the Flow. */
  readonly byHand = new Set<string>();
  /** Targets, and outcomes, that cannot be read. */
  readonly computed: At[] = [];
  readonly unread: At[] = [];
  readonly dropped: Dropped[] = [];
  /** What each handler calls its context. */
  readonly contexts = new Map<string, Context>();

  constructor(readonly calls: Map<string, CallMade> = new Map<string, CallMade>()) {}

  end(state: string, kind: string): void {
    this.ends.set(state, (this.ends.get(state) ?? new Set()).add(kind));
  }

  edge(edge: Edge): void {
    const isThere = this.edges.some((other) => (
      other.source === edge.source && other.target === edge.target && other.by === edge.by &&
      other.place.node === edge.place.node
    ));
    if (!isThere) this.edges.push(edge);
  }

  note(list: At[], state: string, place: Place): void {
    if (!isListed(list, state, place.node)) list.push({ state, place });
  }
}

function isListed(list: readonly At[], state: string, node: Node): boolean {
  return list.some((other) => other.state === state && other.place.node === node);
}

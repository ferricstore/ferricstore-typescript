/** The rules: what in a workflow does not fit together, and how to correct it. */
import { FIRST_STATE, type Begin, type Flows, type Place, type Unread, type Workflow } from "./flows.js";
import { END_STATES, Graph, RESERVED } from "./graph.js";
import { Guards } from "./guards.js";
import { readHandlers } from "./handlers.js";
import type { Edge, Reading } from "./reading.js";
import { quoted, Repeats, type Text } from "./repeats.js";
import { byText, likeness, Results, type Diagnostic, type Severity } from "./results.js";
import { viewOf, type WorkflowView } from "./view.js";

/** A place that nothing can be said about before the program runs. */
export interface UnreadPlace {
  readonly file: string;
  readonly line: number;
  readonly what: string;
}

/** The result of a run. */
export interface Report {
  readonly files: number;
  readonly views: readonly WorkflowView[];
  readonly diagnostics: readonly Diagnostic[];
  readonly suppressed: number;
  readonly unread: readonly UnreadPlace[];
}

/** Apply every rule to every workflow. `external` are states that other programs handle. */
export function check(flows: Flows, external: readonly string[] = []): Report {
  const { project, workflows } = flows;
  const guards = new Guards(project);
  const repeats = new Repeats(project, guards);
  const readings = new Map(workflows.map((flow) => [flow, readHandlers(flows, flow, guards)]));
  const results = new Results(project);
  const views: WorkflowView[] = [];
  const unread = new Map<unknown, UnreadPlace>();
  for (const [flow, reading] of readings) {
    const graph = new Graph(flows, flow, readings, external);
    const rules = new Rules(graph, results);
    rules.apply();
    rules.recommend(repeats);
    views.push(viewOf(graph));
    for (const { place, what } of unreadIn(flow, reading)) {
      if (!unread.has(place.node)) unread.set(place.node, { file: place.file.label, line: place.line, what });
    }
  }
  results.checkComments();
  return {
    files: project.files.length, views: views.sort(byPlace), diagnostics: results.sorted(),
    suppressed: results.suppressed, unread: [...unread.values()].sort(byPlace)
  };
}

function byPlace(one: { file: string; line: number }, other: { file: string; line: number }): number {
  return byText(one.file, other.file) || one.line - other.line;
}

/** The places in a workflow that cannot be read. */
function unreadIn(flow: Workflow, reading: Reading): Unread[] {
  const isAHandler = new Set([...flow.handlers.values()].filter((each) => each.function == null).map(({ place }) => place.node));
  return [
    ...flow.unread, ...reading.computed.map(({ place }) => ({ place, what: "the name of the next state" })),
    ...reading.unread.map(({ place }) => ({
      place, what: isAHandler.has(place.node) ? "the handler" : "what this returns"
    }))
  ];
}

/** The rules for one workflow. */
class Rules {
  private readonly flow: Workflow;

  constructor(private readonly graph: Graph, private readonly results: Results) {
    this.flow = graph.flow;
  }

  /** Find everything that is wrong with this workflow. */
  apply(): void {
    this.missingHandlers();
    this.firstState();
    this.firstStateOfChildren();
    this.handlersOfTheServer();
    this.endlessLoops();
    this.unreachedStates();
    this.computedTargets();
    this.droppedOutcomes();
  }

  /** Find what a second run of a handler would do twice. */
  recommend(repeats: Repeats): void {
    const { graph } = this;
    const hasPartitions = graph.starts().some(({ namesAPartition }) => namesAPartition);
    const facts = { order: graph.byLine, comesAgain: (state: string) => graph.comesAgain(state), hasPartitions };
    for (const { code, place, state, ...text } of repeats.find(graph.own.calls.values(), facts)) {
      this.add(code, "recommendation", place, state, text);
    }
  }

  private add(code: string, severity: Severity, place: Place, state: string, text: Text): void {
    this.results.add(code, severity, place, { workflow: this.flow.name, state }, text);
  }

  // FLOW001 and FLOW002

  private missingHandlers(): void {
    const byTarget = new Map<string, Edge[]>();
    for (const edge of this.ownEdges()) {
      const isEndOfParent = edge.by === "children" && END_STATES.has(edge.target);
      if (edge.by === "wait" || edge.by === "retries" || isEndOfParent) continue;
      byTarget.set(edge.target, [...byTarget.get(edge.target) ?? [], edge]);
    }
    for (const [target, edges] of byTarget) {
      const isRefused = RESERVED.has(target);
      const [first] = edges.toSorted((one, other) => (
        (isRefused ? Number(other.sure) - Number(one.sure) : 0) ||
        byText(one.place.file.label, other.place.file.label) || one.place.line - other.place.line
      ));
      if (first == null) continue;
      if (isRefused) this.refused(target, first);
      else if (this.graph.needsAHandler(target)) this.missing(target, first, edges);
    }
  }

  /** The ways that this workflow opens itself, and those of signals that may be for it. */
  private ownEdges(): Edge[] {
    const { graph } = this;
    const mine = new Set(graph.flows.signals.filter(({ workflow }) => workflow === this.flow).map(({ place }) => place));
    const left = new Set([...this.flow.handlers.keys(), ...graph.own.edges.map(({ target }) => target)]);
    const signals = graph.edges.filter(({ by }) => by === "signal").flatMap((edge) => {
      if (mine.has(edge.place)) return [edge];
      // A signal of a client can be for another workflow with a state of the same name.
      if (!left.has(edge.source)) return [];
      // The server refuses its own states for every workflow.
      if (RESERVED.has(edge.target)) return [edge];
      const isHandled = graph.flows.workflows.some(({ handlers }) => handlers.has(edge.target));
      return isHandled ? [] : [{ ...edge, sure: false }];
    });
    return [...graph.own.edges, ...signals];
  }

  private refused(target: string, { source, sure, place }: Edge): void {
    this.add("FLOW001", sure ? "error" : "warning", place, source, {
      message: `"${source}" ${sure ? "goes" : "may go"} to "${target}", which the server refuses`,
      why: "only the server puts a Flow in this state, so the Flow is not moved",
      fix: `write ${RESERVED.get(target) ?? ""}`
    });
  }

  private missing(target: string, edge: Edge, edges: readonly Edge[]): void {
    const sure = this.graph.isAllRead(target, edges.map(({ place }) => place)) && edges.some((each) => each.sure);
    const lines = edges.filter(({ place }) => place.file === edge.place.file).map(({ place }) => place.line);
    const others = [...new Set(lines)].sort((one, other) => one - other).slice(1);
    const also = others.length === 0 ? "" : ` (also on line ${others.join(", ")})`;
    let why = "no worker takes a Flow in this state, so it stays there";
    let fix = this.advice(target);
    if (edge.by === "step") {
      why = "if the worker dies after this line, no other worker goes on with the Flow";
      fix = "add a handler for it that does what comes after this line";
    } else if (edges.every(({ waits }) => waits)) {
      why = "no worker takes a Flow in this state, also not when the time has come";
      fix = `${this.meant(target)}add a handler for it. It runs when the time has come, unless a signal moves the Flow before`;
    }
    this.add("FLOW001", sure ? "error" : "warning", edge.place, edge.source, {
      message: `"${edge.source}" goes to "${target}", which has no handler${also}`,
      why: `${why}${sure ? "" : "; not all of the code can be read, so this may be right"}`,
      fix
    });
  }

  private meant(state: string): string {
    const near = [...this.graph.handled].sort().map((other) => ({ other, like: likeness(state, other) }))
      .filter(({ like }) => like >= 0.8).sort((one, other) => other.like - one.like);
    return near[0] == null ? "" : `write "${near[0].other}" if that is what you mean, or `;
  }

  private advice(state: string): string {
    return `${this.meant(state)}add a handler for it. If the Flow waits there on purpose, for a signal or another ` +
      "program, add no handler, which would end the wait: mark the line with // flow: external";
  }

  private firstState(): void {
    const { graph } = this;
    if (graph.handled.size === 0) return;
    let isTold = false;
    for (const flow of [...graph.family, ...graph.starters]) {
      const first = graph.missingFirst(flow);
      if (first == null) continue;
      if (first === FIRST_STATE && flow.handlers.size > 0) isTold = true;
      if (flow !== this.flow && !graph.starters.includes(flow)) continue;
      graph.firstIsMissing = true;
      this.wrongFirst(flow, first);
    }
    for (const begin of graph.begins) {
      const state = begin.states.values.find((each) => graph.needsAHandler(each));
      if (state == null || (isTold && !begin.isNamed)) continue;
      graph.firstIsMissing = true;
      this.wrongBegin(begin, state);
    }
  }

  private wrongFirst({ first, firstIsGiven, place }: Workflow, state: string): void {
    const isSure = first?.sure === true && this.graph.isAllRead(state, [place]);
    this.add("FLOW002", isSure ? "error" : "warning", place, state, {
      message: firstIsGiven ? `Flows start in "${state}", which has no handler`
        : `no initialState is given, so Flows start in "${state}", with no handler`,
      why: "no worker takes a new Flow, so nothing happens",
      fix: firstIsGiven ? this.advice(state) : `set initialState to the first state, such as "${this.graph.firstHandler()}"`
    });
  }

  private wrongBegin({ states, isNamed, place }: Begin, state: string): void {
    const isSure = states.sure && this.graph.isAllRead(state, [place]);
    this.add("FLOW002", isSure ? "error" : "warning", place, state, {
      message: `this starts a Flow of type "${this.flow.type ?? this.flow.name}" in "${state}", which has no handler`,
      why: "no worker takes it, so nothing happens",
      fix: isNamed ? this.advice(state)
        : `name the state, state: "${this.graph.begin()}", or use start() of the workflow, which knows the first one`
    });
  }

  private firstStateOfChildren(): void {
    const { first, handlers, isMadeHere, place, type } = this.flow;
    if (type == null || !this.graph.flows.childTypes.has(type) || handlers.size === 0 || !isMadeHere) return;
    if (!this.graph.needsAHandler(FIRST_STATE) || first?.values.includes(FIRST_STATE) === true) return;
    this.add("FLOW002", this.graph.isAllRead(FIRST_STATE) ? "error" : "warning", place, FIRST_STATE, {
      message: `children of type "${type}" start in "${FIRST_STATE}", which has no handler`,
      why: "a child always starts there: initialState counts only for start(). No worker takes the child, and its " +
        "parent waits for ever",
      fix: `call the first state "${FIRST_STATE}", in initialState and at its handler. When Flows of this type are ` +
        "also started in another way, a function may handle both states"
    });
  }

  // FLOW003

  private endlessLoops(): void {
    const { graph } = this;
    const stuck = [...this.flow.handlers.keys()].filter((state) => (
      ![...graph.reach([state])].some((other) => graph.about(other).mayEnd)
    ));
    const told = new Set<string>();
    for (const state of stuck.sort(graph.byLine)) {
      const loop = graph.reach([state]);
      // Only the loop itself is told, not the states that lead to it.
      if (told.has(state) || ![...loop].every((other) => graph.reach([other]).has(state))) continue;
      for (const other of loop) told.add(other);
      this.endlessLoop(state, loop);
    }
  }

  private endlessLoop(state: string, loop: ReadonlySet<string>): void {
    const { edges, flows, byLine } = this.graph;
    const waits = edges.some((edge) => edge.waits && loop.has(edge.source));
    const isSure = !waits && flows.signals.every(({ leaves }) => leaves != null);
    const others = [...loop].filter((other) => other !== state).sort(byLine);
    const leads = others.length === 0 ? "it only leads back to itself" : `it only leads to ${quoted(others)} and back`;
    const place = this.flow.handlers.get(state)?.place ?? this.flow.place;
    this.add("FLOW003", isSure ? "error" : "warning", place, state, {
      message: `"${state}" goes on for ever: ${leads}`,
      why: `nothing in these states completes or fails the Flow${waits ? ", so it ends only when something outside ends it" : ""}`,
      fix: `return complete() or fail({ error }) when the work is done${
        waits ? ". If it is meant to go on until it is cancelled, add // flow: ignore FLOW003" : ""}`
    });
  }

  // FLOW004

  private handlersOfTheServer(): void {
    for (const { state, place } of this.flow.handlers.values()) {
      if (!RESERVED.has(state)) continue;
      this.add("FLOW004", "warning", place, state, {
        message: `the handler of "${state}" never runs`,
        why: "only the server puts a Flow in this state, and no worker takes it from there",
        fix: "give the state another name, and end the Flow there with complete() or fail({ error })"
      });
    }
  }

  private unreachedStates(): void {
    const { graph } = this;
    // A forgotten `return` is told by itself, not once more for each state after it.
    const meant = graph.own.dropped.flatMap(({ state, outcome }) => (
      outcome.targets?.values.map((target) => ({ source: state, target })) ?? []
    ));
    const waiting = new Set([...graph.unreached(meant) ?? []].filter((state) => !RESERVED.has(state)).sort(graph.byLine));
    while (waiting.size > 0) {
      const isBehindAnother = (state: string): boolean => graph.edges.some(({ source, target }) => (
        target === state && source !== state && waiting.has(source)
      ));
      const state = [...waiting].find((each) => !isBehindAnother(each)) ?? [...waiting][0] ?? "";
      for (const other of graph.reach([state])) waiting.delete(other);
      const handler = this.flow.handlers.get(state);
      if (handler == null) continue;
      this.add("FLOW004", "warning", handler.place, state, {
        message: `no Flow comes to "${state}"`,
        why: `nothing leads there from "${graph.begin()}"`,
        fix: "go to it from another state, or remove it when no Flow is in it any more"
      });
    }
  }

  // FLOW005 and FLOW006

  private computedTargets(): void {
    for (const { state, place } of this.graph.own.computed) {
      this.add("FLOW005", "warning", place, state, {
        message: `where "${state}" goes cannot be read here`,
        why: "the name of the next state is computed, so nothing checks that it has a handler",
        fix: "write the names out, for example with an if for each state"
      });
    }
  }

  private droppedOutcomes(): void {
    for (const { state, place, outcome, sure } of this.graph.own.dropped) {
      const code = place.file.code(place.node);
      const isBuilt = place.node === outcome.node;
      this.add("FLOW006", sure ? "error" : "warning", place, state, {
        message: `"${state}" ${isBuilt ? "builds" : "calls"} ${code} but does not return it`,
        why: `only what a handler returns counts, and one that returns nothing completes the Flow${
          sure ? "" : "; it returns something else later, so this may be right"}`,
        fix: `return ${code}${sure ? "" : ", if that is the answer"}`
      });
    }
  }
}

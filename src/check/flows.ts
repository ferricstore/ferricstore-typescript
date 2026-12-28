/** The workflows in the code: where each starts, its handlers, and who else moves its Flows. */
import type { Names, Project, Table } from "./names.js";
import { fileOf, SDK, type SourceFile } from "./source.js";
import {
  argumentOf, bare, isCall, isFunction, isMember, isName, isNothing, lastLineOf, lineOf, methodOf, ownerOf,
  returnedValues, walk, type Call, type FunctionNode, type Node
} from "./syntax.js";

/** Where a Flow starts when nothing else is said, and where each child starts. */
export const FIRST_STATE = "queued";
const STATE_NAME = "the name of the state";

/** A piece of code that a message is about. */
export interface Place {
  readonly file: SourceFile;
  readonly node: Node;
  /** The line that is shown. */
  readonly line: number;
  /** The last line whose comments are about it. */
  readonly last: number;
}

/** A piece of code that says something about a workflow, and that cannot be read. */
export interface Unread {
  readonly place: Place;
  readonly what: string;
}

/** A function that handles a state. Without a function it cannot be read. */
export interface Handler {
  readonly state: string;
  readonly function?: FunctionNode;
  /** The call that makes the function: `charging("ship")`. */
  readonly maker?: Call;
  /** What the function is given to: `logged(charge)`. That decides what is returned. */
  readonly wrappers: readonly Call[];
  readonly place: Place;
  readonly retryPolicy?: Node;
}

/** A workflow. */
export interface Workflow {
  readonly name: string;
  readonly type: string | undefined;
  readonly place: Place;
  readonly first: Names | undefined;
  readonly firstIsGiven: boolean;
  readonly handlers: Map<string, Handler>;
  /** Names of states that cannot be read. It may have more handlers then. */
  readonly unread: Unread[];
  /** False for an object that has handlers, but nothing shows how it was made. */
  readonly isMadeHere: boolean;
}

/** A `signal` call that moves a Flow. What cannot be read is `undefined`. */
export interface Signal {
  readonly leaves: Names | undefined;
  readonly enters: Names | undefined;
  readonly workflow: Workflow | undefined;
  readonly place: Place;
}

/** States that other code names for Flows of a type. `undefined` stands for any or unknown. */
export interface Mention {
  readonly type: string | undefined;
  readonly states: Names | undefined;
  readonly file: SourceFile;
}

/** A call that starts a Flow, and whether it names the state itself. */
export interface Start {
  readonly workflow: Workflow | undefined;
  readonly type: string | undefined;
  readonly namesAState: boolean;
  readonly namesAPartition: boolean;
}

/** A call that puts a new Flow in a state by itself, whatever the workflow says. */
export interface Begin {
  readonly workflow: Workflow | undefined;
  readonly type: string | undefined;
  readonly states: Names;
  /** False when the state is left out, and it is `queued`. */
  readonly isNamed: boolean;
  readonly place: Place;
}

/** Everything the files say about workflows. */
export interface Flows {
  readonly project: Project;
  readonly workflows: readonly Workflow[];
  readonly signals: readonly Signal[];
  /** States that a worker loop without a workflow takes Flows from. */
  readonly claimed: readonly Mention[];
  /** States that Flows are put in by other calls than an outcome or a signal. */
  readonly entered: readonly Mention[];
  readonly starts: readonly Start[];
  /** Workflows without handlers: a program makes one to start Flows with it. */
  readonly starters: readonly Workflow[];
  readonly begins: readonly Begin[];
  /** The types of children that a handler starts. */
  readonly childTypes: ReadonlySet<string>;
}

/** The place of a piece of code. */
export function placeOf(node: Node): Place {
  return { file: fileOf(node), node, line: lineOf(node), last: lastLineOf(node) };
}

/** The place of a call in a chain: the line of its name, and not that of the first call. */
function placeOfCall(call: Call, last = lastLineOf(call)): Place {
  const callee = bare(call.callee);
  return { file: fileOf(call), node: call, line: lineOf(isMember(callee) ? callee.property : call), last };
}

/** Collect the workflows of all files, with their handlers and signals. */
export function findFlows(project: Project): Flows {
  return new Finder(project).find();
}

class Finder {
  private readonly byNode = new Map<Node, Workflow>();
  private readonly signals: Signal[] = [];
  private readonly claimed: Mention[] = [];
  private readonly entered: Mention[] = [];
  private readonly starts: Start[] = [];
  private readonly begins: Begin[] = [];
  private readonly childTypes = new Set<string>();

  constructor(private readonly project: Project) {}

  find(): Flows {
    const calls = this.project.files.flatMap((file) => file.calls);
    for (const call of calls) this.workflow(call);
    for (const call of calls) this.registration(call);
    for (const call of calls) this.otherCall(call);
    for (const file of this.project.files) {
      if (file.usesSdk) for (const object of file.objects) this.object(object);
    }
    const hasHandlers = (flow: Workflow): boolean => (
      flow.handlers.size > 0 || flow.unread.some(({ what }) => what === STATE_NAME)
    );
    const all = [...this.byNode.values()];
    const starters = all.filter((flow) => !hasHandlers(flow) && flow.isMadeHere);
    const { begins, claimed, entered, project, signals, starts, childTypes } = this;
    return { project, workflows: all.filter(hasHandlers), signals, claimed, entered, starts, starters, begins, childTypes };
  }

  // Workflows

  private workflow(call: Call): void {
    const place = this.placeOfOptions(call);
    if (place == null) return;
    const options = this.project.options(call, place);
    const type = this.project.option(call, place, "type");
    if (type == null && options.whole) return;
    const name = this.project.text(type);
    const given = this.project.option(call, place, "initialState");
    const queued: Names = { values: [FIRST_STATE], sure: true };
    // `super({ type: "order" })` makes the object of the class around it.
    const made = call.callee.type === "Super" ? fileOf(call).classAround(call) ?? call : call;
    this.byNode.set(made, {
      name: name ?? this.variable(call) ?? "workflow",
      type: name,
      place: placeOfCall(call),
      first: given != null ? this.project.names(given) : options.whole ? queued : undefined,
      firstIsGiven: given != null,
      handlers: new Map(),
      unread: [],
      isMadeHere: true
    });
  }

  /** Where the options of a workflow are, when a call makes one. */
  private placeOfOptions(call: Call): number | undefined {
    if (call.callee.type === "Super") {
      const parent = fileOf(call).classAround(call)?.superClass;
      return parent != null && this.project.sdkName(parent) === "Workflow" ? 1 : undefined;
    }
    if (call.type === "NewExpression") return this.project.sdkName(call.callee) === "Workflow" ? 1 : undefined;
    if (methodOf(call) !== "workflow") return undefined;
    const owner = ownerOf(call);
    const maker = owner == null ? undefined : this.project.code(owner);
    const isClient = isCall(maker) && this.project.sdkName(maker.callee) === "WorkflowClient";
    return isClient || this.project.options(call, 0).entries.some(({ name }) => name === "type") ? 0 : undefined;
  }

  /** The name that the code gives to what a call returns. */
  private variable(call: Call): string | undefined {
    let inner: Node = call;
    for (const parent of fileOf(call).around(call)) {
      if (parent.type === "VariableDeclarator") return isName(parent.id) ? parent.id.name : undefined;
      if (parent.type === "ClassProperty" && isName(parent.key)) return parent.key.name;
      // `workflow(...).state(...)` is the same workflow.
      if (!isMember(parent) && !(isCall(parent) && parent.callee === inner) && parent.type !== "AwaitExpression") return undefined;
      inner = parent;
    }
    return undefined;
  }

  /** The workflow that an expression stands for. */
  private workflowOf(node: Node, steps = 0): Workflow | undefined {
    const value = bare(node);
    const found = value.type === "ThisExpression" ? fileOf(value).classAround(value) : this.project.code(value);
    if (found == null || steps > MAX_STEPS) return undefined;
    const known = this.byNode.get(found);
    if (known != null || !isCall(found)) return known;
    if (methodOf(found) === "state") {
      // A chain may be long, so it is not followed one function call for each part.
      let owner: Node | undefined = found;
      while (isCall(owner) && methodOf(owner) === "state") owner = bareOwner(owner);
      return owner == null ? undefined : this.workflowOf(owner, steps + 1);
    }
    const maker = this.project.code(found.callee);
    if (maker == null) return undefined;
    if (this.byNode.has(maker)) return this.byNode.get(maker);
    if (!isFunction(maker)) return undefined;
    for (const answer of returnedValues(maker)) {
      const flow = this.workflowOf(answer, steps + 1);
      if (flow != null) return flow;
    }
    return undefined;
  }

  /** The workflows an expression may be: a parameter is what each caller gives for it. */
  private workflowsOf(node: Node, steps = 0): Workflow[] {
    const flow = this.workflowOf(node);
    if (flow != null || steps > MAX_STEPS) return flow == null ? [] : [flow];
    let owner: Node | undefined = bare(node);
    while (isCall(owner) && methodOf(owner) === "state") owner = bareOwner(owner);
    if (owner == null) return [];
    return [...new Set(this.project.origins(owner, (each) => this.workflowOf(each) != null).flatMap((value) => this.workflowsOf(value, steps + 1)))];
  }

  private onlyWorkflowOf(node: Node | undefined): Workflow | undefined {
    const flows = node == null ? [] : this.workflowsOf(node);
    return flows.length === 1 ? flows[0] : undefined;
  }

  // Handlers

  private registration(call: Call): void {
    const [state, handler, options] = call.arguments;
    const owner = ownerOf(call);
    if (methodOf(call) !== "state" || owner == null || state == null || handler == null) return;
    let flows = this.workflowsOf(owner);
    if (flows.length === 0) {
      if (!fileOf(call).usesSdk || !this.isPerhapsAHandler(handler)) return;
      flows = [this.partOfAWorkflow(owner)];
    }
    const retryPolicy = options == null ? undefined : this.project.option(call, 2, "retryPolicy");
    for (const [name, node] of this.turns(state, handler)) {
      const names = this.project.names(name);
      const about = this.handler(node);
      const last = about.function == null || fileOf(about.function) !== fileOf(call) ? lineOf(call)
        : lineOf(about.function.body);
      const place = placeOfCall(call, last);
      for (const flow of flows) {
        if (names?.sure !== true) flow.unread.push({ place, what: STATE_NAME });
        // The last one counts, as in the SDK.
        else for (const each of names.values) flow.handlers.set(each, { ...about, state: each, place, retryPolicy });
      }
    }
  }

  private isPerhapsAHandler(node: Node): boolean {
    return this.project.function(node) != null || this.project.parameter(node) != null;
  }

  /** The states and handlers of a `.state(name, handler)` in a loop, or in a function that is called several times. */
  private turns(state: Node, handler: Node): [state: Node | undefined, handler: Node | undefined][] {
    const states = this.project.each(state);
    const handlers = this.project.each(handler);
    if (states != null || handlers != null) {
      const length = Math.max(states?.length ?? 0, handlers?.length ?? 0);
      return Array.from({ length }, (_none, turn) => [
        states == null ? state : states[turn], handlers == null ? handler : handlers[turn]
      ]);
    }
    const name = this.project.parameter(state);
    const given = this.project.parameter(handler);
    const made = name?.function ?? given?.function;
    if (made == null || (name != null && given != null && name.function !== given.function)) return [[state, handler]];
    const calls = this.project.callsOf(made);
    if (calls.length === 0) return [[state, handler]];
    return calls.map((call) => [
      name == null ? state : this.project.givenFor(name, call), given == null ? handler : this.project.givenFor(given, call)
    ]);
  }

  private handler(node: Node | undefined): Pick<Handler, "function" | "maker" | "wrappers"> {
    const wrappers: Call[] = [];
    let current = node;
    for (let steps = 0; current != null && steps < MAX_STEPS; steps += 1) {
      const target = this.project.target(current);
      if (target != null) return { ...target, wrappers };
      const call = this.project.code(current);
      if (!isCall(call)) break;
      // A function of another package gets the handler, and gives one back.
      wrappers.push(call);
      current = call.arguments.find((argument) => (
        this.project.target(argument) != null || isCall(this.project.code(argument))
      ));
    }
    return { wrappers };
  }

  /** Handlers are added to something that was made elsewhere, such as a parameter. */
  private partOfAWorkflow(node: Node): Workflow {
    let owner = bare(node);
    while (isCall(owner) && methodOf(owner) === "state") owner = bareOwner(owner) ?? owner;
    const binding = this.project.parameter(owner);
    const key = binding?.node ?? this.project.code(owner) ?? owner;
    const known = this.byNode.get(key);
    if (known != null) return known;
    const place = placeOf(owner);
    const flow: Workflow = {
      name: place.file.code(owner),
      type: undefined,
      place,
      first: undefined,
      firstIsGiven: false,
      handlers: new Map(),
      unread: [{ place, what: "which workflow this is" }],
      isMadeHere: false
    };
    this.byNode.set(key, flow);
    return flow;
  }

  // Who else moves Flows

  private otherCall(call: Call): void {
    const name = methodOf(call) ?? "";
    if (this.project.sdkName(call.callee) === "waitForChildren" || name === "spawnChildren") {
      for (const argument of call.arguments.slice(0, 2)) this.children(argument);
    } else if (name === "signal") {
      this.signal(call);
    } else if (/^(?:claim(?:Due|Jobs)|complete(?:Jobs|Flows)AndClaim(?:Jobs|Flows))$/u.test(name)) {
      const place = name.startsWith("claim") ? 0 : 1;
      const states = this.project.option(call, place + 1, "state", "states");
      this.mention(this.claimed, call, states, argumentOf(call, place));
    } else if (name === "queue") {
      const type = this.project.option(call, 0, "type");
      const states = this.project.option(call, 0, "state");
      const queued = { type: this.project.text(type), states: { values: [FIRST_STATE], sure: true }, file: fileOf(call) };
      if (type != null && states == null) this.claimed.push(queued);
      else if (type != null) this.mention(this.claimed, call, states, type);
    } else if (/^(?:create|enqueue|start)/u.test(name)) {
      this.start(call, name === "createMany" ? 2 : 1);
    } else if (name === "scheduleCreate") {
      this.scheduled(call);
    } else if (/^(?:advance|step|transition)/u.test(name)) {
      const target = this.project.option(call, 1, "toState");
      if (target != null) this.mention(this.entered, call, target, undefined);
    }
  }

  private start(call: Call, place: number): void {
    const states = this.project.option(call, place, "state", "initialState");
    const type = this.project.option(call, place, "type");
    const workflow = this.onlyWorkflowOf(ownerOf(call));
    if (states != null) this.mention(this.entered, call, states, type);
    if (BEGINS.has(methodOf(call) ?? "")) this.begin(call, workflow, this.project.text(type), states, place);
    this.starts.push({
      workflow,
      type: this.project.text(type),
      namesAState: states != null || !this.project.options(call, place).whole,
      namesAPartition: this.project.option(call, place, "partitionKey") != null
    });
  }

  /** Where `client.create` starts a Flow. Without a state that is `queued`. */
  private begin(call: Call, workflow: Workflow | undefined, type: string | undefined, state: Node | undefined, place: number): void {
    const owner = ownerOf(call);
    let states: Names | undefined = { values: [FIRST_STATE], sure: true };
    if (state != null) states = this.project.list(state);
    else if (workflow != null || !this.project.options(call, place).whole) return; // It knows the first state itself.
    if (states == null) return;
    if (workflow == null) {
      const isClient = owner == null ? false : this.isAClient(owner);
      if (type == null || isClient === false || !fileOf(call).usesSdk) return;
      states = { values: states.values, sure: states.sure && isClient === true };
    }
    this.begins.push({ workflow, type, states, isNamed: state != null, place: placeOfCall(call) });
  }

  /** Whether an object is a client of this SDK. `undefined` when nobody can tell. */
  private isAClient(node: Node, steps = 0): boolean | undefined {
    const { project } = this;
    if (steps > MAX_STEPS) return undefined;
    if (project.outside(node) != null) return project.sdkName(node) != null;
    const made = project.code(node);
    if (isCall(made)) {
      const maker = project.function(made.callee);
      if (maker == null) return project.outside(made.callee) == null ? undefined : project.sdkName(made.callee) != null;
      return agreed(returnedValues(maker).map((answer) => this.isAClient(answer, steps + 1)));
    }
    const named = project.outsideTypeOf(node);
    if (named != null) return named.startsWith(`${SDK}.`);
    const origins = project.origins(node, (each) => project.outsideTypeOf(each) != null);
    return agreed(origins.map((given) => this.isAClient(given, steps + 1)));
  }

  /** The Flow that a schedule makes each time. */
  private scheduled(call: Call): void {
    const table = this.project.table(this.project.option(call, 1, "target"));
    const type = this.project.text(namedIn(table, "type"));
    const state = namedIn(table, "state");
    const states = state == null ? { values: [FIRST_STATE], sure: true } : this.project.names(state);
    if (type == null || states == null || !table.whole) return;
    this.begins.push({ workflow: undefined, type, states, isNamed: state != null, place: placeOfCall(call) });
  }

  /** The Flows in `[{ id, type: "encode" }]` and in `sizes.map((size) => ({ id, type: "encode" }))`. */
  private children(node: Node): void {
    const list = this.project.code(node);
    for (const part of list == null ? [] : walk(list)) {
      if (part.type !== "ObjectExpression") continue;
      const type = this.project.text(namedIn(this.project.table(part), "type"));
      if (type == null || namedIn(this.project.table(part), "id") == null) continue;
      this.entered.push({ type, states: { values: [FIRST_STATE], sure: true }, file: fileOf(part) });
      this.childTypes.add(type);
    }
  }

  /** `exhaustedTo` of a retry policy, and the `target` of a schedule. */
  private object(node: Node): void {
    const table = this.project.table(node);
    const exhausted = namedIn(table, "exhaustedTo");
    if (exhausted != null) this.mention(this.entered, node, exhausted, undefined);
    const type = this.project.text(namedIn(table, "type"));
    const states = this.project.names(namedIn(table, "state"));
    if (type != null && states != null) this.entered.push({ type, states, file: fileOf(node) });
  }

  private mention(mentions: Mention[], at: Node, states: Node | undefined, type: Node | undefined): void {
    mentions.push({ type: this.project.text(type), states: this.project.list(states), file: fileOf(at) });
  }

  private signal(call: Call): void {
    const enters = this.project.option(call, 1, "transitionTo");
    const { whole } = this.project.options(call, 1);
    // Without it, a signal only leaves a note.
    if (enters == null && (whole || !fileOf(call).usesSdk || call.arguments.length < 2)) return;
    const ways = this.waysOf(call, enters);
    for (const [leaves, target] of ways) {
      this.signals.push({ leaves, enters: target, workflow: this.onlyWorkflowOf(ownerOf(call)), place: placeOf(call) });
    }
  }

  /** From where to where a signal leads. For a function that sends signals, each call of it is one. */
  private waysOf(call: Call, enters: Node | undefined): [Names | undefined, Names | undefined][] {
    const leaves = this.project.option(call, 1, "ifState");
    const own: [Names | undefined, Names | undefined] = [this.project.list(leaves), this.project.names(enters)];
    const parameters = [leaves, enters].map((node) => (node == null ? undefined : this.project.parameter(node)));
    const made = parameters.find((each) => each != null)?.function;
    if (made == null || (own[0] != null && own[1] != null)) return [own];
    const calls = this.project.callsOf(made);
    if (calls.length === 0) return [own];
    return calls.map((each) => {
      const [left, right] = parameters.map((parameter) => (
        parameter == null ? undefined : this.project.givenFor(parameter, each)
      ));
      return [own[0] ?? this.project.list(left), own[1] ?? this.project.names(right)];
    });
  }
}

const MAX_STEPS = 6;
/** The calls of a client, and of a workflow, that make Flows. */
const BEGINS = new Set(["create", "createMany", "enqueue", "enqueueMany", "start", "startAndClaim", "startMany"]);

/** What all of them say, or `undefined`. */
function agreed(answers: readonly (boolean | undefined)[]): boolean | undefined {
  const [first] = answers;
  return answers.every((each) => each === first) ? first : undefined;
}

function bareOwner(call: Call): Node | undefined {
  const owner = ownerOf(call);
  return owner == null ? undefined : bare(owner);
}

function namedIn(table: Table, name: string): Node | undefined {
  const value = table.entries.findLast((entry) => entry.name === name)?.value;
  return isNothing(value) ? undefined : value;
}

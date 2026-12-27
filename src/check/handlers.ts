/**
 * What a handler can do with its Flow: every state it may move it to, and every way it may end.
 *
 * A handler is followed line by line with the state the Flow is in at that line, because `ctx.step`
 * and `ctx.advance` move the Flow while the handler goes on. Functions of your own that it calls are
 * followed too. Both sides of an `if` count, whatever the condition says.
 */
import type * as t from "@babel/types";
import { placeOf, type Handler, type Workflow } from "./flows.js";
import { STRAIGHT, type Guards, type Made, type Way } from "./guards.js";
import { either, variableOf, type Names, type Project, type Table, type Target } from "./names.js";
import {
  byPlace, held, isHeld, isKnown, isMade, join, nameOfState, namesOf, numberOf, outcomeOf, outcomesIn, PARKED, PLAIN,
  Point, SOMEWHERE, union, type Outcome, type Values
} from "./points.js";
import { Reading, type Context, type Edge } from "./reading.js";
import { defaultValue, fileOf, scopesIn, type Binding } from "./source.js";
import {
  argumentOf, bare, childrenOf, isCall, isClass, isCode, isFunction, isMember, isName, isNothing, methodOf, nameOfKey,
  parameterOf, propertyOf, returnedValues, startOf, walk, type Call, type FunctionNode, type Node
} from "./syntax.js";

const ENDS: Readonly<Record<string, "completed" | "failed" | "release" | "retry">> = {
  complete: "completed", fail: "failed", release: "release", retry: "retry"
};
/** Methods of `ctx.client` that move or end the Flow by hand. */
const BY_HAND = /^(?:advance|cancel|complete|fail|release|retry|rewind|spawnChildren|step|transition)/u;
/** Methods of a promise that give what it held when nothing went wrong. */
const KEEPS_THE_VALUE = new Set(["catch", "finally"]);
/** Methods of a list or a table that put something in it. */
const KEEPS = new Set(["add", "push", "set", "unshift"]);
const MAX_DEPTH = 25;

type Parameter = Extract<Binding, { kind: "parameter" }>;
type Returns = { readonly point: Point; readonly values: Values }[];

/** The lines that leave a loop or a `switch`, or start the next round. */
interface Loop {
  readonly label: string | undefined;
  readonly isSwitch: boolean;
  readonly breaks: Point[];
  readonly continues: Point[];
}

/** What a call gives to the parameters of a function, by `keyOf` of the parameter. */
interface Given {
  /** The parameters that are the context of the handler. */
  readonly contexts: ReadonlySet<string>;
  readonly names: ReadonlyMap<string, Names>;
  readonly functions: ReadonlyMap<string, Target>;
}

/** One function that is being followed. */
interface Frame {
  readonly node: FunctionNode;
  /** The function that this one is written in, up to the handler or function of your own. */
  readonly root: FunctionNode;
  readonly given: Given;
  readonly context: Context | undefined;
  readonly way: Way;
  readonly returns: Returns;
  readonly loops: Loop[];
  /** For each `try` around the line: every point at which its body may throw. */
  readonly tries: Point[][];
}

/** Follow every handler of a workflow. */
export function readHandlers(project: Project, workflow: Workflow, guards: Guards): Reading {
  const reading = new Reading();
  const reader = new Reader(project, reading, guards);
  for (const handler of workflow.handlers.values()) {
    if (handler.function == null) reading.note(reading.unread, handler.state, handler.place);
    else reader.handler(handler, handler.function);
    // What a function of another package makes of it may leave the outcome out.
    if (handler.wrappers.length > 0) reading.raises.add(handler.state);
  }
  return reading;
}

/** Tells a parameter from others, also from another part of the same object. */
function keyOf({ function: owner, place, path }: Pick<Parameter, "function" | "place" | "path">): string {
  return [numberOf(owner), place, ...path].join(".");
}

class Reader {
  private readonly active: string[] = [];
  /** The function that the others are followed from: the handler. */
  private first: FunctionNode | undefined;
  /** The active functions that something in them comes back to. */
  private readonly comesBack = new Set<string>();
  /** The functions without an end that wait for one of those. */
  private readonly open: string[] = [];
  private readonly known = new Map<string, Returns>();
  /** Where the Flow was before each `ctx.step`: there it still is when the result was stored before. */
  private readonly before = new Map<Node, readonly string[]>();

  constructor(private readonly project: Project, private reading: Reading, private readonly guards: Guards) {}

  handler(handler: Handler, node: FunctionNode): void {
    const nothing: Given = { contexts: new Set(), names: new Map(), functions: new Map() };
    const outer = handler.maker == null ? nothing : this.givenByMaker(handler.maker, nothing);
    const contexts = new Set(outer.contexts).add(keyOf({ function: node, place: 0, path: [] }));
    const context = contextOf(node, []);
    if (context != null) this.reading.contexts.set(handler.state, context);
    const start = new Point([handler.state]);
    for (const { point, values } of this.follow(node, node, start, { ...outer, contexts }, context, STRAIGHT)) {
      for (const state of point.states) for (const outcome of values) this.settle(state, outcome);
    }
  }

  /** What becomes of the Flow when the handler returns this. */
  private settle(state: string, outcome: Outcome): void {
    if (!isKnown(state)) return;
    const name = nameOfState(state);
    const { kind, node } = outcome;
    if (kind === "plain" || kind === "applied") {
      // After a step the Flow is in the next state, and that one's handler goes on.
      if (!isHeld(state)) this.reading.end(name, "completed");
    } else if (node == null) {
      this.reading.end(name, kind);
    } else if (kind === "unread") {
      this.reading.note(this.reading.unread, name, placeOf(node));
    } else if (kind === "transition") {
      this.way([state], outcome.targets, "transition", node, outcome.waits);
    } else if (kind === "children") {
      this.children([state], outcome.targets, outcome.after ?? [], node);
    } else {
      this.reading.end(name, kind);
    }
  }

  private way(states: readonly string[], targets: Names | undefined, by: Edge["by"], node: Node, waits = false): void {
    const place = placeOf(node);
    for (const source of namesOf(states)) {
      if (targets == null) this.reading.note(this.reading.computed, source, place);
      else for (const target of targets.values) this.reading.edge({ source, target, by, place, sure: targets.sure, waits });
    }
  }

  private children(states: readonly string[], waiting: Names | undefined, after: readonly (Names | undefined)[], node: Node): void {
    this.way(states, waiting, "wait", node);
    if (waiting == null) return;
    for (const targets of after) {
      if (targets == null) this.way(states, undefined, "children", node);
      else this.way(waiting.values, targets, "children", node);
    }
  }

  // Functions

  /** Follow a function, and tell where it returns and with what. */
  private follow(
    node: FunctionNode, root: FunctionNode, start: Point, given: Given, context: Context | undefined, way: Way
  ): Returns {
    const around = new Set([node, ...fileOf(node).around(node)].filter(isFunction).map((each) => `${numberOf(each)}.`));
    const isSeen = (key: string): boolean => around.has(`${key.split(".")[0] ?? ""}.`);
    const key = [
      numberOf(node), start.key, [...given.contexts].filter(isSeen).sort().join(" "),
      JSON.stringify([...given.names].filter(([name]) => isSeen(name))),
      [...given.functions].filter(([name]) => isSeen(name)).map(([name, target]) => (
        `${name}=${numberOf(target.function)}/${target.maker == null ? "" : numberOf(target.maker)}`
      )).join(" "),
      JSON.stringify(way)
    ].join("#");
    const known = this.known.get(key);
    if (known != null) return known;
    const active = `${numberOf(node)}#${start.key}`;
    if (this.active.includes(active)) {
      this.comesBack.add(active);
      return []; // It calls itself: that adds nothing new.
    }
    const unread = (place: Node): Returns => [{ point: start, values: [outcomeOf({ kind: "unread", node: place })] }];
    if (this.active.length === 0) this.first = node;
    // One place for all that is too deep, so that it is no new way each time.
    if (this.active.length > MAX_DEPTH) return unread(this.first ?? node);
    this.active.push(active);
    const frame: Frame = { node, root, given, context, way, returns: [], loops: [], tries: [] };
    if (node.body.type === "BlockStatement") {
      const end = this.block(node.body.body, start, frame);
      if (end != null) frame.returns.push({ point: end, values: PLAIN });
    } else {
      frame.returns.push(...this.ways(node.body, start, frame));
    }
    this.active.pop();
    let returns = distinct(frame.returns);
    const isAround = this.comesBack.delete(active);
    if (this.comesBack.size > 0) {
      // It comes back to a function around it, and only that one can tell. Until then it is known to
      // have no end, so that it is followed once.
      if (returns.length === 0) this.open.push(key);
    } else {
      for (const each of this.open.splice(0)) this.known.delete(each);
      // No code runs in a circle for ever: there is another function, which is not in the files.
      if (returns.length === 0 && isAround) returns = unread(node);
    }
    this.known.set(key, returns);
    return returns;
  }

  /** Follow a function of your own that a call is for. */
  private own(
    { function: node, maker }: Target, call: Call | undefined, point: Point, frame: Frame, values: readonly Values[] = []
  ): Returns {
    const outer = maker == null ? frame.given : this.givenByMaker(maker, frame.given, frame);
    const given = this.given(node, call, outer, frame);
    const paths = parametersOf(node).filter((each) => given.contexts.has(keyOf(each)));
    const isInner = node !== frame.root && [...fileOf(node).around(node)].includes(frame.root);
    const [path] = paths;
    // A function in the handler sees the handler's own `ctx`.
    const context = path == null ? (isInner ? frame.context : undefined) : contextOf(node, path.path, path.place);
    const root = isInner ? frame.root : node;
    const way = call == null ? frame.way : this.guards.way(call, frame.root, frame.way);
    // It sees the variables around it, but not those of the function that calls it. A function that
    // calls itself has its own ones each time.
    const own = scopesIn(node);
    let start = isInner ? point.exchange(own) : new Point(point.states);
    node.params.forEach((parameter, place) => {
      const name = parameterOf(parameter);
      const outcomes = values[place] ?? [];
      if (isName(name) && outcomes.length > 0) start = start.with(variableOf(name), outcomes);
    });
    return this.follow(node, root, start, given, context, way).map(({ point: end, values: answer }) => ({
      point: isInner ? end.exchange(own, point) : new Point(end.states, point.values), values: answer
    }));
  }

  private given(node: FunctionNode, call: Call | undefined, outer: Given, frame?: Frame): Given {
    const contexts = new Set(outer.contexts);
    const names = new Map(outer.names);
    const functions = new Map(outer.functions);
    for (const parameter of parametersOf(node)) {
      const key = keyOf(parameter);
      const value = call == null ? undefined : this.project.givenFor(parameter, call) ?? defaultValue(parameter);
      const text = value == null ? undefined : this.names(value, frame);
      const target = value == null ? undefined : this.functionIn(value, frame) ?? this.project.target(value);
      if (value != null && frame != null && this.contextPath(value, frame)?.length === 0) contexts.add(key);
      else contexts.delete(key);
      if (text == null) names.delete(key);
      else names.set(key, text);
      if (target == null) functions.delete(key);
      else functions.set(key, target);
    }
    return { contexts, names, functions };
  }

  /** What `charging("ship")` gives to the function in which the handler is made. */
  private givenByMaker(maker: Call, outer: Given, frame?: Frame): Given {
    const owner = this.project.function(maker.callee);
    return owner == null ? outer : this.given(owner, maker, outer, frame);
  }

  /** The function that a parameter stands for, when the caller gave one. */
  private functionIn(node: Node, frame: Frame | undefined): Target | undefined {
    const parameter = frame == null ? undefined : this.project.parameter(node);
    return parameter == null ? undefined : frame?.given.functions.get(keyOf(parameter));
  }

  // Statements

  private block(statements: readonly Node[], start: Point, frame: Frame): Point | undefined {
    let point: Point | undefined = start;
    for (const statement of statements) {
      if (point == null) return undefined;
      mayFail(point, frame);
      point = this.statement(statement, point, frame);
    }
    return point;
  }

  private statement(node: Node, point: Point, frame: Frame, label?: string): Point | undefined {
    switch (node.type) {
      case "BlockStatement":
        return this.block(node.body, point, frame);
      case "ReturnStatement":
        if (node.argument == null) frame.returns.push({ point, values: PLAIN });
        else frame.returns.push(...this.ways(node.argument, point, frame));
        return undefined;
      case "ThrowStatement": {
        const { states } = this.value(node.argument, point, frame).point;
        for (const state of namesOf(states)) this.reading.raises.add(state);
        return undefined;
      }
      case "ExpressionStatement":
        return this.unused(node.expression, point, frame);
      case "IfStatement": {
        const [yes, no] = this.sides(node.test, point, frame);
        return join([
          this.statement(node.consequent, yes, frame), node.alternate == null ? no : this.statement(node.alternate, no, frame)
        ]);
      }
      case "LabeledStatement": {
        const loop: Loop = { label: node.label.name, isSwitch: true, breaks: [], continues: [] };
        frame.loops.push(loop);
        const end = this.statement(node.body, point, frame, node.label.name);
        frame.loops.pop();
        return join([end, ...loop.breaks]);
      }
      case "DoWhileStatement":
      case "ForInStatement":
      case "ForOfStatement":
      case "ForStatement":
      case "WhileStatement":
        return this.loop(node, point, frame, label);
      case "BreakStatement":
      case "ContinueStatement": {
        const isBreak = node.type === "BreakStatement";
        const loop = frame.loops.findLast((each) => (
          node.label == null ? (isBreak ? each.label == null || !each.isSwitch : !each.isSwitch)
            : each.label === node.label.name && (isBreak || !each.isSwitch)
        ));
        (isBreak ? loop?.breaks : loop?.continues)?.push(point);
        return undefined;
      }
      case "SwitchStatement":
        return this.switch(node, point, frame);
      case "TryStatement":
        return this.try(node, point, frame);
      case "VariableDeclaration":
        return this.variables(node, point, frame);
      default:
        // A type that is written in a function is no code.
        return isFunction(node) || isClass(node) || !isCode(node) ? point : this.parts(node, point, frame);
    }
  }

  private variables(node: t.VariableDeclaration, point: Point, frame: Frame): Point {
    let current = point;
    for (const { id, init } of node.declarations) {
      if (init == null) continue;
      const { point: after, values } = this.value(init, current, frame);
      current = isName(id) ? after.with(variableOf(id), values) : after;
    }
    return current;
  }

  private loop(
    node: t.DoWhileStatement | t.ForInStatement | t.ForOfStatement | t.ForStatement | t.WhileStatement,
    start: Point, frame: Frame, label: string | undefined
  ): Point | undefined {
    let point = start;
    if (node.type === "ForStatement" && node.init != null) point = this.statement(node.init, point, frame) ?? point;
    const isOverAList = node.type === "ForInStatement" || node.type === "ForOfStatement";
    const test = isOverAList ? node.right : node.test;
    const isEndless = !isOverAList && (test == null || isTrue(test));
    if (test != null && node.type !== "DoWhileStatement") point = this.value(test, point, frame).point;
    for (;;) {
      const loop: Loop = { label, isSwitch: false, breaks: [], continues: [] };
      frame.loops.push(loop);
      let end = this.statement(node.body, point, frame);
      frame.loops.pop();
      end = join([end, ...loop.continues]);
      if (end != null && node.type === "ForStatement" && node.update != null) end = this.parts(node.update, end, frame);
      if (end != null && node.type === "DoWhileStatement") end = this.value(node.test, end, frame).point;
      const again = join([point, end]) ?? point;
      if (again.key === point.key) {
        const finished = node.type === "DoWhileStatement" ? end : point;
        return join([isEndless ? undefined : finished, ...loop.breaks]);
      }
      point = again;
    }
  }

  private switch(node: t.SwitchStatement, start: Point, frame: Frame): Point | undefined {
    const { point } = this.value(node.discriminant, start, frame);
    const loop: Loop = { label: undefined, isSwitch: true, breaks: [], continues: [] };
    frame.loops.push(loop);
    let end: Point | undefined;
    // A case without `break` goes on in the next one.
    for (const each of node.cases) end = this.block(each.consequent, join([point, end]) ?? point, frame);
    frame.loops.pop();
    const takesTheRest = node.cases.some(({ test }) => test == null);
    return join([takesTheRest ? undefined : point, end, ...loop.breaks]);
  }

  private try(node: t.TryStatement, point: Point, frame: Frame): Point | undefined {
    const body = [point];
    frame.tries.push(body);
    const end = this.block(node.block.body, point, frame);
    frame.tries.pop();
    const anywhere = join(body) ?? point;
    const after = join([end, node.handler == null ? undefined : this.block(node.handler.body.body, anywhere, frame)]);
    if (node.finalizer == null) return after;
    const finished = this.block(node.finalizer.body, after ?? anywhere, frame);
    return after == null ? undefined : finished;
  }

  // Conditions

  /** Where the Flow is when a condition holds, and when it does not. */
  private sides(test: Node, start: Point, frame: Frame): [yes: Point, no: Point] {
    const { point } = this.value(test, start, frame);
    const found = this.isApplied(test);
    const before = found == null ? undefined : this.before.get(found.step);
    if (found == null || before == null) return [point, point];
    const replayed = point.moved(before);
    return found.yes ? [point, replayed] : [replayed, point];
  }

  /** `step.applied`: whether the step ran now, or its result was stored before and the Flow did not move. */
  private isApplied(test: Node): { readonly step: Node; readonly yes: boolean } | undefined {
    const value = bare(test);
    if (value.type === "UnaryExpression" && value.operator === "!") {
      const inner = this.isApplied(value.argument);
      return inner == null ? undefined : { step: inner.step, yes: !inner.yes };
    }
    if (value.type === "BinaryExpression" && value.right.type === "BooleanLiteral") {
      const inner = this.isApplied(value.left);
      if (inner == null || !/^[!=]==?$/u.test(value.operator)) return undefined;
      return { step: inner.step, yes: inner.yes === (value.right.value === value.operator.startsWith("=")) };
    }
    let owner: Node | undefined;
    if (isMember(value) && propertyOf(value) === "applied") owner = value.object;
    else if (isCall(value) && this.project.sdkName(value.callee) === "isAlreadyAppliedOutcome") owner = argumentOf(value, 0);
    else if (isName(value)) {
      const binding = this.project.lookup(value);
      if (binding?.kind === "part" && binding.name === "applied") owner = binding.of;
    }
    const step = owner == null ? undefined : this.project.code(owner);
    return step == null ? undefined : { step, yes: true };
  }

  // Expressions

  /** An expression on a line of its own: an outcome in it is lost. */
  private unused(node: Node, point: Point, frame: Frame): Point {
    const { point: after, values } = this.value(node, point, frame);
    const call = bare(node);
    if (!isCall(call)) return after;
    const isDirect = this.made(call, frame) != null;
    if (!isDirect && this.project.function(call.callee) == null) return after;
    const outcome = [...values].sort(byPlace).find((each) => isMade(each) && (isDirect || each.kind !== "completed"));
    const [state] = namesOf(point.states);
    if (outcome == null || state == null || this.reading.dropped.some(({ place }) => place.node === node)) return after;
    const answersLater = returnedValues(frame.node).some((answer) => startOf(answer) > startOf(call));
    this.reading.dropped.push({ state, place: placeOf(node), outcome, sure: outcome.node === call || !answersLater });
    return after;
  }

  /** Follow an expression, and tell every outcome it may be. */
  private value(node: Node, point: Point, frame: Frame): { readonly point: Point; readonly values: Values } {
    const ways = this.ways(node, point, frame);
    return { point: join(ways.map((way) => way.point)) ?? point, values: union(...ways.map(({ values }) => values)) };
  }

  /** Follow an expression, and tell which outcome belongs to which state of the Flow. */
  private ways(node: Node, point: Point, frame: Frame): Returns {
    const value = bare(node);
    if (isFunction(value) || isClass(value)) return [{ point, values: PLAIN }];
    if (isCall(value)) return this.call(value, point, frame);
    if (isMember(value)) return [this.member(value, point, frame)];
    switch (value.type) {
      case "Identifier":
        return [{ point, values: this.variable(value, point) }];
      case "ConditionalExpression": {
        const [yes, no] = this.sides(value.test, point, frame);
        return [...this.ways(value.consequent, yes, frame), ...this.ways(value.alternate, no, frame)];
      }
      case "LogicalExpression":
        return this.either(value, point, frame);
      case "AssignmentExpression": {
        const target = bare(value.left);
        if (!isName(target)) return this.kept(value.left, value.right, point, frame);
        return this.ways(value.right, point, frame).map(({ point: end, values }) => ({
          point: end.with(variableOf(target), values), values
        }));
      }
      case "SequenceExpression": {
        let current = point;
        for (const part of value.expressions.slice(0, -1)) current = this.value(part, current, frame).point;
        const last = value.expressions.at(-1);
        return last == null ? [{ point: current, values: PLAIN }] : this.ways(last, current, frame);
      }
      case "TaggedTemplateExpression": {
        const after = this.parts(value, point, frame);
        this.note(value, after, frame);
        mayFail(after, frame);
        return [{ point: after, values: PLAIN }];
      }
      case "ObjectProperty":
        return [this.held(value.computed ? [value.key, value.value] : [value.value], point, frame)];
      case "ArrayExpression":
      case "ObjectExpression":
      case "SpreadElement":
        return [this.held(childrenOf(value), point, frame)];
      default:
        return [{ point: this.parts(value, point, frame), values: PLAIN }];
    }
  }

  /** What holds outcomes and gives them back: `{ paid: transition("ship") }[answer]`. */
  private held(parts: readonly Node[], start: Point, frame: Frame): { point: Point; values: Values } {
    let point = start;
    const found: Values[] = [];
    for (const part of parts) {
      const { point: after, values } = this.value(part, point, frame);
      point = after;
      found.push(outcomesIn(values));
    }
    const values = union(...found);
    return { point, values: values.length === 0 ? PLAIN : values };
  }

  private member(node: t.MemberExpression | t.OptionalMemberExpression, point: Point, frame: Frame): { point: Point; values: Values } {
    if (node.computed) return this.held([node.object, node.property], point, frame);
    const { point: after, values } = this.value(node.object, point, frame);
    const found = this.project.code(node);
    if (found != null && found !== node) return { point: after, values: this.madeIn(found) };
    // `answer.next` for something that got an outcome before.
    const made = values.filter(isMade);
    return { point: after, values: made.length === 0 ? PLAIN : made };
  }

  /** `answer.next = transition("ship")`. */
  private kept(target: Node, value: Node, start: Point, frame: Frame): Returns {
    const { point, values } = this.value(value, this.parts(target, start, frame), frame);
    let owner = bare(target);
    while (isMember(owner)) owner = bare(owner.object);
    const made = values.filter(isMade);
    if (!isName(owner) || made.length === 0) return [{ point, values }];
    const name = variableOf(owner);
    return [{ point: point.with(name, union(point.values.get(name) ?? [], made)), values }];
  }

  /** `a || b`: an outcome counts as true, so `b` matters only when `a` is none. */
  private either(node: t.LogicalExpression, point: Point, frame: Frame): Returns {
    const done: Returns = [];
    const going: Point[] = [];
    for (const { point: end, values } of this.ways(node.left, point, frame)) {
      const made = outcomesIn(values);
      const plain = values.filter(({ kind }) => kind === "plain");
      const [stays, goesOn] = node.operator === "&&" ? [plain, values] : [made, plain];
      if (stays.length > 0) done.push({ point: end, values: stays });
      if (goesOn.length > 0) going.push(end);
    }
    const start = join(going);
    return start == null ? done : [...done, ...this.ways(node.right, start, frame)];
  }

  private variable(node: t.Identifier, point: Point): Values {
    const values = point.values.get(variableOf(node));
    if (values != null) return values;
    const found = this.project.code(node);
    return found == null ? PLAIN : this.madeIn(found);
  }

  /** The outcomes in code that runs before the handler: `const DONE = complete()`. */
  private madeIn(node: Node): Values {
    if (!isCall(node) && node.type !== "ArrayExpression" && node.type !== "ObjectExpression") return PLAIN;
    const parts = isCall(node) ? [node] : [...walk(node)].filter(isCall);
    const made = parts.map((part) => this.made(part)).filter((outcome) => outcome != null);
    return made.length === 0 ? PLAIN : union(made);
  }

  /** Follow the calls in a node, whatever it is. */
  private parts(node: Node, start: Point, frame: Frame): Point {
    let point = start;
    for (const child of childrenOf(node)) point = this.value(child, point, frame).point;
    return point;
  }

  // Calls

  private call(node: Call, start: Point, frame: Frame): Returns {
    const callee = bare(node.callee);
    let { point, values: owner } = isMember(callee) ? this.value(callee.object, start, frame) : { point: start, values: PLAIN };
    const given: Values[] = [];
    for (const part of node.arguments) {
      const { point: after, values } = this.value(part, point, frame);
      point = after;
      given.push(outcomesIn(values));
    }
    this.note(node, point, frame);
    mayFail(point, frame);
    const made = this.made(node, frame);
    if (made != null) return [{ point, values: [made] }];
    const path = this.contextPath(callee, frame);
    if (path != null) return this.contextCall(path, node, point, frame);
    owner = outcomesIn(owner);
    const outcomes = union(owner, ...given);
    const target = this.functionIn(callee, frame) ?? this.project.target(callee);
    const callbacks = this.callbacks(node, target, point, frame);
    const isStandard = this.project.isStandard(callee) || (isMember(callee) && propertyOf(callee) === "then");
    if (target != null && node.type !== "NewExpression") return this.own(target, node, callbacks.point, frame, given);
    if (isStandard) {
      const list = isMember(callee) ? bare(callee.object) : undefined;
      if (isName(list) && outcomes.length > 0 && KEEPS.has(methodOf(node) ?? "")) {
        return [{ point: callbacks.point.with(variableOf(list), outcomes), values: PLAIN }];
      }
      const passed = callbacks.values.length === 0 || KEEPS_THE_VALUE.has(methodOf(node) ?? "") ? outcomes : [];
      const values = union(callbacks.values, passed);
      return [{ point: callbacks.point, values: values.length === 0 ? PLAIN : values }];
    }
    if (outcomes.some(({ kind }) => kind !== "applied")) return this.givenAway(node, outcomes, callbacks.point);
    // `await db.transaction(async (tx) => transition("ship"))` gives what the function in it returns.
    if (callbacks.values.length > 0) return [{ point: callbacks.point, values: callbacks.values }];
    if (node.arguments.some((argument) => this.holdsTheContext(argument, frame))) {
      // It may return an outcome, or move the Flow.
      for (const state of namesOf(point.states)) this.reading.byHand.add(state);
      return [{ point: callbacks.point, values: [outcomeOf({ kind: "unread", node })] }];
    }
    return [{ point: callbacks.point, values: PLAIN }];
  }

  private note(made: Made, point: Point, frame: Frame): void {
    const key = `${numberOf(made)} ${JSON.stringify(frame.way)} ${numberOf(frame.root)}`;
    let known = this.reading.calls.get(key);
    if (known == null) {
      known = { made, root: frame.root, context: frame.context, way: frame.way, states: new Set() };
      this.reading.calls.set(key, known);
    }
    for (const state of namesOf(point.states)) known.states.add(state);
  }

  /** Follow the functions that a call gets, as in `items.map(async (item) => ...)`. */
  private callbacks(node: Call, target: Target | undefined, start: Point, frame: Frame): { point: Point; values: Values } {
    // A function of your own calls what it is given, and is followed there.
    if (target != null) return { point: start, values: [] };
    const ends = [start];
    const found: Values[] = [];
    for (const argument of node.arguments) {
      const given = this.functionIn(argument, frame) ?? this.project.target(argument);
      if (given == null) continue;
      for (const { point, values } of this.own(given, undefined, start, frame)) {
        ends.push(point);
        found.push(outcomesIn(values));
      }
    }
    return { point: join(ends) ?? start, values: union(...found) };
  }

  /** `audit(transition("ship"))` of another package: it may give the outcome back, or keep it. */
  private givenAway(node: Call, given: Values, point: Point): Returns {
    const parts = new Set(walk(node));
    if (given.some((outcome) => outcome.node != null && parts.has(outcome.node))) {
      for (const state of namesOf(point.states)) this.reading.note(this.reading.unread, state, placeOf(node));
    }
    return [{ point, values: [outcomeOf({ kind: "unread", node })] }];
  }

  private holdsTheContext(node: Node, frame: Frame): boolean {
    if (this.contextPath(node, frame)?.length === 0) return true;
    const value = bare(node);
    return value.type === "ObjectExpression" && value.properties.some((part) => (
      part.type !== "ObjectMethod" && this.contextPath(part.type === "SpreadElement" ? part.argument : part.value, frame)?.length === 0
    ));
  }

  /** The texts an expression may be. A parameter is what this call gives for it. */
  private names(node: Node | undefined, frame?: Frame): Names | undefined {
    if (node == null || frame == null) return this.project.names(node);
    const value = bare(node);
    if (value.type === "ConditionalExpression") {
      return either([this.names(value.consequent, frame), this.names(value.alternate, frame)]);
    }
    if (value.type === "LogicalExpression") return either([this.names(value.left, frame), this.names(value.right, frame)]);
    const parameter = this.project.parameter(value);
    const given = parameter == null ? undefined : frame.given.names.get(keyOf(parameter));
    return given ?? this.project.names(node);
  }

  /** The outcome that a call of `transition`, `complete` or another one makes. */
  private made(call: Call, frame?: Frame): Outcome | undefined {
    const name = this.project.sdkName(call.callee);
    if (name == null) return undefined;
    const end = ENDS[name];
    if (end != null) return outcomeOf({ kind: end, node: call });
    if (name === "transition") {
      const targets = this.names(argumentOf(call, 0), frame);
      return outcomeOf({ kind: "transition", node: call, targets, waits: this.hasATime(this.project.options(call, 1)) });
    }
    if (name !== "waitForChildren") return undefined;
    const ends = this.ignoresFailedChildren(call, frame) ? ["success"] : ["success", "failure"];
    const [waiting, ...after] = ["waitState", ...ends].map((option) => (
      this.names(this.project.option(call, 1, option), frame)
    ));
    return outcomeOf({ kind: "children", node: call, targets: waiting, after });
  }

  /**
   * Whether children that failed never send their parent to the state `failure`. With `wait: "any"`
   * it goes there when not one of them went well.
   */
  private ignoresFailedChildren(call: Call, frame?: Frame): boolean {
    const [failed, wait] = ["onChildFailed", "wait"].map((option) => this.project.option(call, 1, option));
    const is = (node: Node | undefined, text: string): boolean => {
      const values = this.names(node, frame)?.values;
      return values?.length === 1 && values[0] === text;
    };
    return is(failed, "ignore") && (wait == null || is(wait, "all"));
  }

  private hasATime({ entries, whole }: Table): boolean {
    return !whole || entries.some(({ name, value }) => name === "runAtMs" && !isNothing(value));
  }

  // The context

  /** What a name is in the context of the handler: `["flow", "signal"]` for `ctx.flow.signal`. */
  private contextPath(node: Node, frame: Frame, steps = 0): readonly string[] | undefined {
    const value = bare(node);
    if (steps > MAX_DEPTH) return undefined;
    if (isMember(value)) {
      const name = propertyOf(value);
      const owner = name == null ? undefined : this.contextPath(value.object, frame, steps + 1);
      return owner == null || name == null ? undefined : [...owner, name];
    }
    const binding = isName(value) ? this.project.lookup(value) : undefined;
    switch (binding?.kind) {
      case "parameter": {
        for (let length = 0; length <= binding.path.length; length += 1) {
          const key = keyOf({ ...binding, path: binding.path.slice(0, length) });
          if (frame.given.contexts.has(key)) return binding.path.slice(length);
        }
        return undefined;
      }
      case "part": {
        const owner = this.contextPath(binding.of, frame, steps + 1);
        return owner == null ? undefined : [...owner, binding.name];
      }
      case "value": {
        const inner = bare(binding.node);
        return inner !== value && (isName(inner) || isMember(inner)) ? this.contextPath(inner, frame, steps + 1) : undefined;
      }
      default:
        return undefined;
    }
  }

  private contextCall(path: readonly string[], node: Call, point: Point, frame: Frame): Returns {
    const name = path.join(".");
    const parked = (): Returns => [{ point: point.moved([PARKED]), values: PLAIN }];
    if (name === "step") return this.step(node, point, frame);
    if (name === "advance" || name === "flow.stepContinue") return this.moved(node, argumentOf(node, 0), point, frame);
    if (name === "flow.transition") {
      const targets = this.names(argumentOf(node, 0), frame);
      this.way(point.states, targets, "transition", node, this.hasATime(this.project.options(node, 1)));
      return parked();
    }
    if (name === "flow.spawnChildren") {
      const ends = this.ignoresFailedChildren(node, frame) ? ["success"] : ["success", "failure"];
      const [wait, waiting, ...after] = ["wait", "waitState", ...ends].map((option) => (
        this.names(this.project.option(node, 1, option), frame)
      ));
      if (wait?.values[0] === "none") this.way(point.states, after[0], "transition", node);
      else this.children(point.states, waiting, after, node);
      return parked();
    }
    const [owner, method = ""] = path;
    const end = owner === "flow" ? ENDS[method] : undefined;
    if (end != null) {
      for (const state of namesOf(point.states)) this.reading.end(state, end);
      return parked();
    }
    if (owner === "client" && BY_HAND.test(method) && this.isAboutThisFlow(node, frame)) {
      for (const state of namesOf(point.states)) this.reading.byHand.add(state);
    }
    return [{ point: this.callbacks(node, undefined, point, frame).point, values: PLAIN }];
  }

  private isAboutThisFlow(node: Call, frame: Frame): boolean {
    const [first] = node.arguments;
    const path = first == null ? undefined : this.contextPath(first, frame);
    return path?.[0] === "id" || path?.[0] === "job";
  }

  private step(node: Call, point: Point, frame: Frame): Returns {
    const run = this.project.option(node, 0, "run");
    if (run != null) this.run(run, point, frame);
    return this.moved(node, this.project.option(node, 0, "toState"), point, frame);
  }

  /** `ctx.step` and `ctx.advance` move the Flow, and the handler goes on. */
  private moved(node: Call, target: Node | undefined, point: Point, frame: Frame): Returns {
    const targets = this.names(target, frame);
    this.before.set(node, point.states);
    this.way(point.states, targets, "step", node);
    const values = [outcomeOf({ kind: "applied", node })];
    return [{ point: point.moved(targets == null ? [SOMEWHERE] : targets.values.map(held)), values }];
  }

  /** Follow what `ctx.step` runs, for its calls only: what it returns is a value. */
  private run(run: Node, point: Point, frame: Frame): void {
    const target = this.functionIn(run, frame) ?? this.project.target(run);
    if (target == null) return;
    const whole = this.reading;
    this.reading = new Reading(whole.calls);
    // What was followed for its calls is followed once more when it is called for its outcome.
    const way = { ...this.guards.way(run, frame.root, frame.way), inStep: true };
    this.own(target, undefined, new Point(point.states), { ...frame, way });
    this.reading = whole;
  }
}

/** The parameters of a function, and the names in `{ id, order }`. */
function parametersOf(node: FunctionNode): Parameter[] {
  return [...fileOf(node).innerScope(node).names.values()].flatMap((bound) => (
    bound[0]?.binding.kind === "parameter" && bound[0].binding.function === node ? [bound[0].binding] : []
  ));
}

/** What a function calls its context, which is at this place among its parameters. */
function contextOf(node: FunctionNode, path: readonly string[], place = 0): Context | undefined {
  const parameter = node.params[place];
  let target: Node | undefined = parameter == null ? undefined : parameterOf(parameter);
  for (const name of path) target = target == null ? undefined : partNamed(target, name);
  if (isName(target)) return { name: target.name };
  const id = target == null ? undefined : partNamed(target, "id");
  return target == null ? undefined : isName(id) ? { id: id.name } : {};
}

function partNamed(pattern: Node, name: string): Node | undefined {
  if (pattern.type !== "ObjectPattern") return undefined;
  const part = pattern.properties.find((each) => each.type === "ObjectProperty" && nameOfKey(each.key) === name);
  return part?.type === "ObjectProperty" ? parameterOf(part.value) : undefined;
}

/** The next thing the code does may throw, and then a `catch` goes on from here. */
function mayFail(point: Point, frame: Frame): void {
  for (const body of frame.tries) if (body.at(-1)?.key !== point.key) body.push(point);
}

function distinct(returns: Returns): Returns {
  const found = new Map(returns.map((each) => [`${each.point.key}#${each.values.map(({ id }) => id).join(",")}`, each]));
  return [...found.values()];
}

function isTrue(node: Node): boolean {
  const value = bare(node);
  return (value.type === "BooleanLiteral" && value.value) || (value.type === "NumericLiteral" && value.value !== 0);
}

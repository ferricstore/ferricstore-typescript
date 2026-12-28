/** The way from a name in the code to what it stands for. */
import { builtinModules } from "node:module";
import type * as t from "@babel/types";
import type { Modules } from "./files.js";
import { defaultValue, fileOf, requiredModule, SDK, type Binding, type Bound, type Scope, type SourceFile } from "./source.js";
import {
  argumentOf, bare, isCall, isClass, isFunction, isMember, isName, isNothing, nameOfKey, parameterOf, propertyOf,
  returnedValues, startOf, walk, type Call, type ClassNode, type FunctionNode, type Node
} from "./syntax.js";

/** What a name stands for: code, something of a module that is not among the files, or a file. */
export type Found =
  | { readonly kind: "code"; readonly node: Node }
  | { readonly kind: "outside"; readonly name: string }
  | { readonly kind: "module"; readonly file: SourceFile };

/** The texts that an expression may be. `sure` when each of them really can occur. */
export interface Names {
  readonly values: readonly string[];
  readonly sure: boolean;
}

/** One entry of a table such as `{ headers }`. */
export interface Entry {
  readonly name: string;
  readonly value: Node;
}

/** A function, and the call that made it: `logged(charge)`. */
export interface Target {
  readonly function: FunctionNode;
  readonly maker?: Call;
}

/** A type, and the file that it is written in. */
export interface Typed {
  readonly type: Node;
  readonly file: SourceFile;
}

/** The entries of a table that can be read. `whole` when there are no others. */
export interface Table {
  readonly entries: readonly Entry[];
  readonly whole: boolean;
}

/** A chain of names this long is a loop of names. */
const MAX_STEPS = 50;
const BUILT_IN = new Set(builtinModules);
const NO_TABLE: Table = { entries: [], whole: false };
const GLOBAL = "global";
/** Names for all that is global. */
const IS_GLOBAL = new Set(["global", "globalThis", "self", "window"]);

/** All files of a run. */
export class Project {
  private callers?: Map<Node, Call[]>;
  private readonly givenTo = new Map<Binding, readonly Node[]>();
  private mentioned?: Map<string, Node[]>;
  private extended?: Set<Node>;
  /** Each question is asked once. Until it is answered there is no answer, so that circles end. */
  private readonly known = new Map<Node, Found | undefined>();
  private readonly texts = new Map<Node, Names | undefined>();
  private readonly tables = new Map<Binding | Node, Table>();
  private readonly types = new Map<Node, Typed | undefined>();
  private readonly added = new Map<SourceFile, ReadonlyMap<string, readonly (() => Table)[]>>();

  constructor(readonly files: readonly SourceFile[], private readonly modules: Modules) {}

  /** Tell what an expression stands for. `undefined` when it cannot be read. */
  resolve(node: Node, steps = 0): Found | undefined {
    if (steps > MAX_STEPS) return undefined;
    const value = bare(node);
    if (!this.known.has(value)) {
      this.known.set(value, undefined);
      this.known.set(value, this.read(value, steps));
    }
    return this.known.get(value);
  }

  private read(value: Node, steps: number): Found | undefined {
    if (isName(value)) {
      const bound = this.lookup(value);
      if (bound != null) return this.follow(bound, value, steps + 1);
      if (this.bindings(value) != null) return undefined; // It has no value yet.
      return { kind: "outside", name: IS_GLOBAL.has(value.name) ? GLOBAL : `${GLOBAL}.${value.name}` };
    }
    if (isMember(value)) return this.member(value, steps + 1);
    if (value.type === "CallExpression") {
      if (value.callee.type === "Import") return undefined;
      const module = requiredModule(value);
      if (module != null) return this.import(module, undefined, fileOf(value), steps + 1);
    }
    return { kind: "code", node: value };
  }

  /** The code that an expression stands for. */
  code(node: Node): Node | undefined {
    const found = this.resolve(node);
    return found?.kind === "code" ? found.node : undefined;
  }

  /** The full name of something in another package: `stripe.Stripe`. */
  outside(node: Node): string | undefined {
    const found = this.resolve(node);
    return found?.kind === "outside" ? found.name : undefined;
  }

  /** The name of a function or class of this SDK, whatever the code calls it. */
  sdkName(node: Node): string | undefined {
    const name = this.outside(node);
    return name?.startsWith(`${SDK}.`) === true ? name.slice(SDK.length + 1) : undefined;
  }

  /** Whether this is a part of the language or of Node, which know nothing of workflows. */
  isStandard(node: Node): boolean {
    const name = this.outside(node);
    if (name != null) return isStandardName(name);
    // `text.trim()`, `[1, 2].map(...)`, `promise.then(...)`.
    const value = bare(node);
    if (!isMember(value) || !STANDARD_METHODS.has(propertyOf(value) ?? "")) return false;
    const owner = this.resolve(value.object);
    if (owner?.kind !== "code") return owner == null;
    if (isCall(owner.node)) return isStandardName(this.outside(owner.node.callee) ?? "");
    return owner.node.type === "ArrayExpression" || owner.node.type.endsWith("Literal");
  }

  /** The value a name has at a place: the last one that it got before. */
  lookup(name: t.Identifier): Binding | undefined {
    const all = this.bindings(name);
    if (all == null) return undefined;
    const isHere = all.scope.function === fileOf(name).scopeOf(name).function;
    const before = isHere ? all.bound.filter((each) => each.at <= startOf(name)) : all.bound;
    return (before.at(-1) ?? all.bound[0])?.binding;
  }

  /** Everything that a name stands for in turn, and the scope that has it. */
  bindings(name: t.Identifier): { readonly bound: readonly Bound[]; readonly scope: Scope } | undefined {
    const scope = fileOf(name).scopeOf(name).owner(name.name);
    const bound = scope?.names.get(name.name);
    return scope == null || bound == null ? undefined : { bound, scope };
  }

  private follow(binding: Binding, at: Node, steps: number): Found | undefined {
    if (steps > MAX_STEPS) return undefined;
    switch (binding.kind) {
      case "value":
        return binding.node === at ? undefined : this.resolve(binding.node, steps + 1);
      case "part": {
        const base = this.resolve(binding.of, steps + 1);
        return base == null ? undefined : this.attribute(base, binding.name, at, steps + 1);
      }
      case "import":
        return this.import(binding.module, binding.name, fileOf(at), steps + 1);
      default:
        return undefined;
    }
  }

  private member(node: t.MemberExpression | t.OptionalMemberExpression, steps: number): Found | undefined {
    const name = propertyOf(node);
    if (name == null) return undefined;
    const owner = bare(node.object);
    if (owner.type === "ThisExpression") {
      const inside = fileOf(node).classAround(node);
      return inside == null ? undefined : this.ofClass(inside, name, node, steps);
    }
    const base = this.resolve(owner, steps + 1);
    const found = base == null ? undefined : this.attribute(base, name, node, steps);
    if (found != null) return found;
    // Only its type is known. That tells what its methods do, and not what its fields hold.
    const type = this.typeOf(node.object);
    const inside = type == null ? undefined : this.classOfType(type);
    const method = inside == null || this.isExtended(inside) ? undefined : this.ofClass(inside, name, node, steps);
    return method?.kind === "code" && isFunction(method.node) ? method : undefined;
  }

  /** Whether an object of this class may be one of another class, with methods of its own. */
  private isExtended(node: ClassNode): boolean {
    this.extended ??= new Set(this.files.flatMap(({ classes }) => classes.flatMap(({ superClass }) => (
      superClass == null ? [] : this.code(superClass) ?? []
    ))));
    return this.extended.has(node);
  }

  private attribute(base: Found, name: string, at: Node, steps: number): Found | undefined {
    if (steps > MAX_STEPS) return undefined;
    if (base.kind === "module") return this.exported(base.file, name, steps + 1);
    if (base.kind === "outside") {
      const root = base.name === GLOBAL && IS_GLOBAL.has(name);
      return { kind: "outside", name: root ? GLOBAL : nameIn(base.name, name) };
    }
    const owner = this.plain(base.node, steps + 1);
    if (owner.type === "ObjectExpression") {
      const value = valueIn(owner, name);
      return value == null ? undefined : this.resolve(value, steps + 1);
    }
    if (owner.type === "TSEnumDeclaration") {
      const member = enumMembers(owner).find((each) => nameOfKey(each.id) === name);
      return member?.initializer == null ? undefined : this.resolve(member.initializer, steps + 1);
    }
    if (isClass(owner)) return this.ofClass(owner, name, at, steps);
    if (!isCall(owner)) return undefined;
    const maker = this.resolve(owner.callee, steps + 1);
    if (maker?.kind !== "code") return undefined;
    if (isClass(maker.node)) return this.ofClass(maker.node, name, at, steps);
    if (!isFunction(maker.node)) return undefined;
    // `const { charge } = handlers()`.
    const answers = returnedValues(maker.node);
    const [answer] = answers;
    const made = answers.length === 1 && answer != null ? this.resolve(answer, steps + 1) : undefined;
    return made?.kind === "code" && made.node.type === "ObjectExpression"
      ? this.attribute(made, name, at, steps + 1) : undefined;
  }

  private ofClass(node: ClassNode, name: string, at: Node, steps: number): Found | undefined {
    const bound = this.memberOf(node, name, steps);
    return bound == null ? undefined : this.follow(bound, at, steps + 1);
  }

  /** A field or method of a class, or of one that it extends. */
  memberOf(node: ClassNode, name: string, steps = 0): Binding | undefined {
    const known = fileOf(node).membersOf(node).get(name);
    // Set more than once: nobody knows which one holds.
    if (known != null) return known.length > 1 ? { kind: "unknown" } : known[0]?.binding;
    const parent = node.superClass == null || steps > MAX_STEPS ? undefined : this.resolve(node.superClass, steps + 1);
    return parent?.kind === "code" && isClass(parent.node) ? this.memberOf(parent.node, name, steps + 1) : undefined;
  }

  private import(module: string, name: string | undefined, importer: SourceFile, steps: number): Found | undefined {
    const file = module === SDK ? undefined : this.modules.find(module, importer);
    if (file == null) {
      const from = module.replace(/^node:/u, "");
      return { kind: "outside", name: name == null || name === "default" ? from : nameIn(from, name) };
    }
    return name == null ? { kind: "module", file } : this.exported(file, name, steps);
  }

  private exported(file: SourceFile, name: string, steps: number): Found | undefined {
    if (steps > MAX_STEPS) return undefined;
    const own = file.exports.get(name);
    if (own != null) {
      const { binding } = own;
      if (binding.kind === "import") return this.import(binding.module, binding.name, file, steps + 1);
      return binding.kind === "value" ? this.resolve(binding.node, steps + 1) : undefined;
    }
    // `require("./file")` and `import * as` give the exports themselves.
    const whole = file.exports.get("default")?.binding;
    if (file.exports.size === 1 && whole?.kind === "value" && name !== "default") {
      const base = this.resolve(whole.node, steps + 1);
      if (base?.kind === "code") return this.attribute(base, name, whole.node, steps + 1);
    }
    for (const module of file.passedOn) {
      const found = this.import(module, name, file, steps + 1);
      if (found != null) return found;
    }
    return undefined;
  }

  /** The value in `Object.freeze(value)` and in `value`. */
  private plain(node: Node, steps = 0): Node {
    const value = bare(node);
    const maker = isCall(value) ? this.resolve(value.callee, steps) : undefined;
    const inner = isCall(value) ? argumentOf(value, 0) : undefined;
    if (inner == null || maker?.kind !== "outside" || maker.name !== `${GLOBAL}.Object.freeze`) return value;
    const found = this.resolve(inner, steps);
    return found?.kind === "code" ? found.node : value;
  }

  // Functions

  /** The function of your own that an expression stands for. */
  function(node: Node, steps = 0): FunctionNode | undefined {
    const found = this.code(node);
    if (isFunction(found)) return found;
    // `this.charge.bind(this)`.
    const isBound = isCall(found) && isMember(bare(found.callee)) && propertyOf(bare(found.callee) as t.MemberExpression) === "bind";
    // `run = run.bind(this)` leads to itself.
    return isBound && steps < MAX_STEPS ? this.function((bare(found.callee) as t.MemberExpression).object, steps + 1) : undefined;
  }

  /** The function that an expression gives, also when a function of your own makes it. */
  target(node: Node): Target | undefined {
    const found = this.function(node);
    if (found != null) return { function: found };
    const call = this.code(node);
    const maker = isCall(call) ? this.function(call.callee) : undefined;
    const [answer, ...others] = maker == null ? [] : returnedValues(maker);
    const made = answer == null || others.length > 0 ? undefined : this.function(answer);
    return made == null || !isCall(call) ? undefined : { function: made, maker: call };
  }

  /** The calls of a function of your own. */
  callsOf(node: Node): readonly Call[] {
    if (this.callers == null) {
      this.callers = new Map();
      for (const file of this.files) {
        for (const call of file.calls) {
          const found = this.code(call.callee);
          const target = isClass(found) ? constructorOf(found) : found;
          if (target == null || !isFunction(target)) continue;
          const known = this.callers.get(target);
          if (known == null) this.callers.set(target, [call]);
          else known.push(call);
        }
      }
    }
    return this.callers.get(node) ?? [];
  }

  /** What the calls of a function give for one of its parameters. */
  given(node: Node): readonly Node[] {
    const binding = this.parameter(node);
    if (binding == null) return [];
    let known = this.givenTo.get(binding);
    if (known == null) {
      const found = this.callsOf(binding.function).map((call) => this.givenFor(binding, call));
      this.givenTo.set(binding, known = found.filter((value) => value != null));
    }
    return known;
  }

  /**
   * What a parameter is in the end, when functions hand it on to each other. A parameter that nobody
   * gives is an end too, and one that `isKnown` says yes to.
   */
  origins(node: Node, isKnown: (node: Node) => boolean = () => false): Node[] {
    const found: Node[] = [];
    const seen = new Set<Binding | Node>([this.identity(node)]);
    const waiting = this.given(node).toReversed();
    for (let each = waiting.pop(); each != null; each = waiting.pop()) {
      const identity = this.identity(each);
      if (seen.has(identity)) continue;
      seen.add(identity);
      const given = isKnown(each) ? [] : this.given(each);
      waiting.push(...given.toReversed());
      if (given.length === 0) found.push(each);
    }
    return found;
  }

  /** The same for each place that names one parameter, and else the place itself. */
  identity(node: Node): Binding | Node {
    return this.parameter(node) ?? bare(node);
  }

  /** What a call gives for a parameter, or for a name in `{ id, total }`. */
  givenFor(binding: Extract<Binding, { kind: "parameter" }>, call: Call): Node | undefined {
    let value = argumentOf(call, binding.place);
    for (const name of binding.path) {
      const table = value == null ? undefined : this.code(value);
      value = table?.type === "ObjectExpression" ? valueIn(table, name) : undefined;
    }
    return value;
  }

  /** The parameter that a name, or `this.name`, stands for. */
  parameter(node: Node): Extract<Binding, { kind: "parameter" }> | undefined {
    const value = bare(node);
    let binding: Binding | undefined;
    if (isName(value)) binding = this.lookup(value);
    else if (isMember(value) && bare(value.object).type === "ThisExpression") {
      const inside = fileOf(value).classAround(value);
      const name = propertyOf(value);
      if (inside != null && name != null) binding = this.memberOf(inside, name);
      // `constructor(orders) { this.orders = orders; }`
      if (binding?.kind === "value") return isName(bare(binding.node)) ? this.parameter(binding.node) : undefined;
    }
    return binding?.kind === "parameter" ? binding : undefined;
  }

  /** What a parameter is when a call does not give it. */
  default(node: Node): Node | undefined {
    const binding = this.parameter(node);
    return binding == null ? undefined : defaultValue(binding);
  }

  // Texts

  /** The texts an expression may be, or `undefined` when that cannot be read. */
  names(node: Node | null | undefined, steps = 0): Names | undefined {
    if (node == null || steps > MAX_STEPS) return undefined;
    if (!this.texts.has(node)) {
      this.texts.set(node, undefined);
      this.texts.set(node, this.readNames(node, steps + 1));
    }
    return this.texts.get(node);
  }

  /** The one text that an expression is. */
  text(node: Node | null | undefined): string | undefined {
    const names = this.names(node);
    return names?.values.length === 1 ? names.values[0] : undefined;
  }

  private readNames(node: Node, steps: number): Names | undefined {
    const value = bare(node);
    switch (value.type) {
      case "StringLiteral":
        return { values: [value.value], sure: true };
      case "TemplateLiteral":
        return this.joined(value.quasis.flatMap((quasi, place) => [
          quasi.value.cooked ?? quasi.value.raw, value.expressions[place] ?? ""
        ]), steps);
      case "BinaryExpression":
        return value.operator === "+" ? this.joined([value.left, value.right], steps) : undefined;
      case "ConditionalExpression":
        return either([this.names(value.consequent, steps), this.names(value.alternate, steps)]);
      case "LogicalExpression":
        return either([this.names(value.left, steps), this.names(value.right, steps)]);
      case "Identifier":
        return this.namesOf(value, steps) ?? this.typed(node);
      default:
    }
    if (isCall(value)) return this.fromAMap(value, steps) ?? this.returned(value, steps) ?? this.typed(node);
    if (!isMember(value)) return this.typed(node);
    if (propertyOf(value) == null) return this.fromATable(value, steps) ?? this.typed(node);
    const found = this.resolve(value, steps);
    if (found?.kind === "code" && found.node !== value) return this.names(found.node, steps);
    // `state.name` in a loop over a list of tables.
    return this.namesOfEach(value, steps) ?? this.typed(node);
  }

  /** The text of `${a}_${b}`, when each part is one text. */
  private joined(parts: readonly (Node | string)[], steps: number): Names | undefined {
    let text = "";
    let sure = true;
    for (const part of parts) {
      const names = typeof part === "string" ? { values: [part], sure: true } : this.names(part, steps);
      if (names?.values.length !== 1) return undefined;
      text += names.values[0] ?? "";
      sure &&= names.sure;
    }
    return { values: [text], sure };
  }

  private namesOf(name: t.Identifier, steps: number): Names | undefined {
    const all = this.bindings(name);
    if (all != null && all.bound.length > 1) {
      const parts = all.bound.map(({ binding }) => (binding.kind === "value" ? this.names(binding.node, steps) : undefined));
      const together = either(parts);
      return together == null ? undefined : { values: together.values, sure: false };
    }
    const binding = all?.bound[0]?.binding;
    const item = this.itemOf(binding);
    if (item != null) return either(this.items(item).map((each) => this.names(each, steps)));
    if (binding?.kind === "part" && /^\d+$/u.test(binding.name)) return undefined;
    const found = this.resolve(name, steps);
    return found?.kind === "code" && found.node !== name ? this.names(found.node, steps) : undefined;
  }

  private namesOfEach(node: t.MemberExpression | t.OptionalMemberExpression, steps: number): Names | undefined {
    const items = this.each(node);
    return items == null ? undefined : either(items.map((item) => this.names(item, steps)));
  }

  /** What an expression is in each turn of the loop that gives it, or `undefined` when none does. */
  each(node: Node): (Node | undefined)[] | undefined {
    const value = bare(node);
    if (isName(value)) {
      const item = this.itemOf(this.lookup(value));
      return item == null ? undefined : this.items(item);
    }
    if (!isMember(value)) return undefined;
    const name = propertyOf(value);
    const owners = name == null ? undefined : this.each(value.object);
    return owners?.map((owner) => {
      const table = owner == null ? undefined : this.code(owner);
      return table?.type === "ObjectExpression" && name != null ? valueIn(table, name) : undefined;
    });
  }

  /** What a name takes from a list, in a loop or in `list.forEach((name) => ...)`. */
  private itemOf(binding: Binding | undefined): Extract<Binding, { kind: "item" }> | undefined {
    if (binding?.kind !== "parameter" || binding.place !== 0) return binding?.kind === "item" ? binding : undefined;
    const call = fileOf(binding.function).parent(binding.function);
    const callee = isCall(call) && call.arguments[0] === binding.function ? bare(call.callee) : undefined;
    const isLoop = isMember(callee) && (propertyOf(callee) === "forEach" || propertyOf(callee) === "map");
    return isLoop ? { kind: "item", of: callee.object, path: binding.path } : undefined;
  }

  /** What a loop takes from a list that is written in the code. */
  private items(binding: Extract<Binding, { kind: "item" }>): (Node | undefined)[] {
    const list = this.code(binding.of);
    if (list?.type === "ArrayExpression") {
      return list.elements.map((element) => this.inside(element, binding.path));
    }
    if (!isCall(list)) return [undefined];
    const maker = this.outside(list.callee);
    const table = argumentOf(list, 0);
    const object = table == null ? undefined : this.plain(this.code(table) ?? table);
    if (object?.type !== "ObjectExpression") return [undefined];
    const [first, ...more] = binding.path;
    return object.properties.map((part) => {
      if (part.type === "SpreadElement" || part.computed) return undefined;
      const value = part.type === "ObjectProperty" ? part.value : part;
      const isKey = maker === `${GLOBAL}.Object.keys` || (maker === `${GLOBAL}.Object.entries` && first === "0");
      if (isKey) return textNode(part.key);
      if (maker === `${GLOBAL}.Object.entries` && first === "1") return this.inside(value, more);
      return maker === `${GLOBAL}.Object.values` ? this.inside(value, binding.path) : undefined;
    });
  }

  private inside(node: Node | null | undefined, path: readonly string[]): Node | undefined {
    let value: Node | undefined = node?.type === "SpreadElement" || node == null ? undefined : node;
    for (const name of path) {
      const table: Node | undefined = value == null ? undefined : this.code(value);
      if (table?.type === "ObjectExpression") value = valueIn(table, name);
      else if (table?.type === "ArrayExpression") value = table.elements[Number(name)] ?? undefined;
      else return undefined;
    }
    return value;
  }

  /** The texts of `NEXT[answer]`. */
  private fromATable(node: t.MemberExpression | t.OptionalMemberExpression, steps: number): Names | undefined {
    const found = this.code(node.object);
    const table = found == null ? undefined : this.plain(found);
    if (table?.type === "TSEnumDeclaration") {
      return unsure(either(enumMembers(table).map((member) => this.names(member.initializer, steps))));
    }
    if (table?.type === "ArrayExpression") {
      return unsure(either(table.elements.map((element) => this.names(element, steps))));
    }
    if (table?.type !== "ObjectExpression") return undefined;
    const key = this.text(node.property);
    const values = key == null ? this.table(table) : undefined;
    if (values != null) return values.whole ? unsure(either(values.entries.map(({ value }) => this.names(value, steps)))) : undefined;
    return key == null ? undefined : unsure(this.names(valueIn(table, key), steps));
  }

  /** The texts of `next.get(answer)`, for a `Map` that is written in the code. */
  private fromAMap(call: Call, steps: number): Names | undefined {
    const callee = bare(call.callee);
    if (!isMember(callee) || propertyOf(callee) !== "get") return undefined;
    const map = this.code(callee.object);
    if (!isCall(map) || this.outside(map.callee) !== `${GLOBAL}.Map`) return undefined;
    const list = argumentOf(map, 0);
    const pairs = list == null ? undefined : this.code(list);
    if (pairs?.type !== "ArrayExpression") return undefined;
    return unsure(either(pairs.elements.map((pair) => this.names(this.inside(pair, ["1"]), steps))));
  }

  /** The texts that a function of your own returns. */
  private returned(call: Call, steps: number): Names | undefined {
    const found = this.function(call.callee);
    return found == null ? undefined : either(returnedValues(found).map((value) => this.names(value, steps)));
  }

  /** The texts that a type names: `"ship" | "refund"`. */
  private typed(node: Node): Names | undefined {
    const type = this.typeOf(node);
    const texts = type == null ? undefined : this.textsOfType(type, 0);
    return texts == null || texts.length === 0 ? undefined : { values: [...new Set(texts)], sure: false };
  }

  /** The type that the code gives to a value: `value as Type`, `name: Type`, or that of a function's result. */
  typeOf(node: Node): Typed | undefined {
    if (!this.types.has(node)) {
      this.types.set(node, undefined);
      this.types.set(node, this.readType(node));
    }
    return this.types.get(node);
  }

  private readType(node: Node): Typed | undefined {
    if (node.type === "AwaitExpression") {
      const found = this.typeOf(node.argument);
      const inner = found?.type.type === "TSTypeReference" && isName(found.type.typeName, "Promise")
        ? found.type.typeArguments?.params[0] : undefined;
      return found == null || inner == null ? found : { type: inner, file: found.file };
    }
    if (node.type === "TSNonNullExpression") return this.typeOf(node.expression);
    if (node.type === "TSAsExpression" || node.type === "TSTypeAssertion") {
      const type = node.typeAnnotation;
      const isConst = type.type === "TSTypeReference" && isName(type.typeName, "const");
      return isConst ? this.typeOf(node.expression) : { type, file: fileOf(node) };
    }
    if (isCall(node)) {
      const maker = this.function(node.callee);
      const type = maker?.returnType;
      return maker != null && type?.type === "TSTypeAnnotation"
        ? { type: type.typeAnnotation, file: fileOf(maker) } : undefined;
    }
    const binding = this.parameter(node);
    const given = binding == null ? undefined : this.typeOfParameter(binding);
    if (given != null) return given;
    if (isMember(node)) {
      const name = propertyOf(node);
      if (name == null) return undefined;
      const inside = bare(node.object).type === "ThisExpression" ? fileOf(node).classAround(node) : undefined;
      if (inside != null) return this.typeOfMember(inside, name);
      const owner = this.typeOf(node.object);
      return owner == null ? undefined : this.typeOfField(owner, name);
    }
    if (!isName(node)) return undefined;
    const written = fileOf(node).scopeOf(node).owner(node.name)?.typesOfNames.get(node.name);
    if (written != null) return { type: written, file: fileOf(node) };
    const declared = this.lookup(node);
    return declared?.kind === "value" && declared.node !== node ? this.typeOf(declared.node) : undefined;
  }

  /** The type that a class gives to a field: `private readonly shop: Shop`. */
  private typeOfMember(node: ClassNode, name: string, steps = 0): Typed | undefined {
    for (const member of node.body.body) {
      if (member.type === "ClassProperty" && nameOfKey(member.key) === name) {
        const type = member.typeAnnotation?.type === "TSTypeAnnotation" ? member.typeAnnotation.typeAnnotation : undefined;
        return type == null ? undefined : { type, file: fileOf(node) };
      }
    }
    const bound = this.memberOf(node, name);
    if (bound?.kind === "parameter") return this.typeOfParameter(bound);
    const parent = node.superClass == null || steps > MAX_STEPS ? undefined : this.code(node.superClass);
    return isClass(parent) ? this.typeOfMember(parent, name, steps + 1) : undefined;
  }

  private typeOfParameter(binding: Extract<Binding, { kind: "parameter" }>): Typed | undefined {
    const target = parameterOf(binding.node);
    const file = fileOf(binding.function);
    const written = "typeAnnotation" in target ? target.typeAnnotation : undefined;
    let found: Typed | undefined = written?.type === "TSTypeAnnotation" ? { type: written.typeAnnotation, file } : undefined;
    for (const name of binding.path) found = found == null ? undefined : this.typeOfField(found, name);
    return found;
  }

  private typeOfField(owner: Typed, name: string): Typed | undefined {
    const inside = this.classOfType(owner);
    if (inside != null) return this.typeOfMember(inside, name);
    const field = this.fieldsOf(owner)?.fields.find((each) => nameOfKey(each.key) === name);
    const type = field?.typeAnnotation?.typeAnnotation;
    const file = this.fieldsOf(owner)?.file;
    return type == null || file == null ? undefined : { type, file };
  }

  /** The fields that `{ id: string }`, or an interface, says there are. */
  fieldsOf(owner: Typed): { readonly fields: readonly t.TSPropertySignature[]; readonly file: SourceFile } | undefined {
    const table = owner.type.type === "TSTypeReference" ? this.typeNamed(owner) : owner;
    const members = table?.type.type === "TSTypeLiteral" ? table.type.members
      : table?.type.type === "TSInterfaceBody" ? table.type.body : undefined;
    if (table == null || members == null) return undefined;
    return { fields: members.filter((each) => each.type === "TSPropertySignature"), file: table.file };
  }

  private textsOfType({ type, file }: Typed, steps: number): string[] | undefined {
    if (steps > MAX_STEPS) return undefined;
    if (type.type === "TSLiteralType") {
      const { literal } = type;
      return literal.type === "StringLiteral" ? [literal.value] : undefined;
    }
    if (type.type === "TSUnionType") {
      const parts = type.types.map((part) => this.textsOfType({ type: part, file }, steps + 1));
      return parts.every((part) => part != null) ? parts.flat() : undefined;
    }
    const named = this.typeNamed({ type, file });
    return named == null ? undefined : this.textsOfType(named, steps + 1);
  }

  /** What `type Name = ...` says about a name. */
  typeNamed({ type, file }: Typed): Typed | undefined {
    if (type.type !== "TSTypeReference" || !isName(type.typeName)) return undefined;
    let name = type.typeName.name;
    let where: SourceFile | undefined = file;
    for (let steps = 0; where != null && steps < MAX_STEPS; steps += 1) {
      const found = where.scope.types.get(name);
      if (found == null) return undefined;
      if (found.kind === "type") return { type: found.node, file: where };
      where = this.modules.find(found.module, where);
      name = where?.exportedTypes.get(found.name ?? "") ?? "";
    }
    return undefined;
  }

  /** The full name of the class that a type names, when it is of another package. */
  outsideOfType(type: Typed): string | undefined {
    const { found, parts } = this.namedBy(type);
    return found?.kind === "outside" ? [found.name, ...parts].join(".") : undefined;
  }

  /** The same for the type of an expression, as far as the code says it. */
  outsideTypeOf(node: Node): string | undefined {
    const type = this.typeOf(node);
    return type == null ? undefined : this.outsideOfType(type);
  }

  /** The class of your own that a type names. */
  private classOfType(type: Typed): ClassNode | undefined {
    const { found, parts } = this.namedBy(type);
    return found?.kind === "code" && isClass(found.node) && parts.length === 0 ? found.node : undefined;
  }

  /** What the first name in a type stands for, and the names after it: `Event` in `Stripe.Event`. */
  private namedBy({ type, file }: Typed): { readonly found?: Found | undefined; readonly parts: readonly string[] } {
    const parts: string[] = [];
    // `Shop | undefined`.
    const [only, ...others] = type.type === "TSUnionType" ? type.types.filter((part) => !isNoValue(part)) : [type];
    if (only?.type !== "TSTypeReference" || others.length > 0) return { parts };
    let name: Node = only.typeName;
    while (name.type === "TSQualifiedName") {
      parts.unshift(name.right.name);
      name = name.left;
    }
    const binding = isName(name) ? file.scope.names.get(name.name)?.[0]?.binding : undefined;
    if (binding?.kind === "import") return { found: this.import(binding.module, binding.name, file, 0), parts };
    return { found: binding?.kind === "value" ? this.resolve(binding.node) : undefined, parts };
  }

  // Lists and tables

  /** The texts in a list, or the one text that is given in place of one. */
  list(node: Node | null | undefined, steps = 0): Names | undefined {
    if (node == null || steps > MAX_STEPS) return undefined;
    const held = this.held(node, steps);
    return held == null ? this.names(node) : either(held);
  }

  private held(node: Node, steps: number): (Names | undefined)[] | undefined {
    const found = this.code(node);
    const value = found == null ? undefined : this.plain(found);
    if (value?.type === "ArrayExpression") {
      return value.elements.flatMap((element) => {
        if (element?.type !== "SpreadElement") return [this.names(element)];
        return this.held(element.argument, steps + 1) ?? [undefined];
      });
    }
    if (!isCall(value) || steps > MAX_STEPS) return undefined;
    const maker = this.outside(value.callee);
    const inner = argumentOf(value, 0);
    if (inner == null) return undefined;
    if (maker === `${GLOBAL}.Set` || maker === `${GLOBAL}.Array.from`) return this.held(inner, steps + 1);
    const table = maker?.startsWith(`${GLOBAL}.Object.`) === true ? this.code(inner) : undefined;
    if (table?.type !== "ObjectExpression") return undefined;
    const { entries, whole } = this.table(table);
    const texts = maker === `${GLOBAL}.Object.keys` ? entries.map(({ name }) => ({ values: [name], sure: true }))
      : maker === `${GLOBAL}.Object.values` ? entries.map((entry) => this.names(entry.value)) : [undefined];
    return whole ? texts : [...texts, undefined];
  }

  /** The entries of `{ a: 1, ...others }`, and of a name for it. */
  table(node: Node | null | undefined): Table {
    if (isNothing(node) || node == null) return { entries: [], whole: true };
    const key = this.identity(node);
    const known = this.tables.get(key);
    if (known != null) return known;
    this.tables.set(key, NO_TABLE);
    const table = this.readTable(node);
    this.tables.set(key, table);
    return table;
  }

  private readTable(node: Node): Table {
    const name = bare(node);
    const table = this.readWrittenTable(node);
    return isName(name) ? together([table, ...this.addedTo(name).map((read) => read())]) : table;
  }

  /** What `headers["a"] = 1`, `headers.set("a", 1)` and the like add to something with a name. */
  private addedTo(name: t.Identifier): readonly (() => Table)[] {
    const file = fileOf(name);
    let added = this.added.get(file);
    if (added == null) this.added.set(file, added = this.additionsIn(file));
    return added.get(variableOf(name)) ?? [];
  }

  private additionsIn(file: SourceFile): Map<string, (() => Table)[]> {
    const found = new Map<string, (() => Table)[]>();
    const add = (name: Node | undefined, read: () => Table): void => {
      if (!isName(name)) return;
      const key = variableOf(name);
      const known = found.get(key);
      if (known == null) found.set(key, [read]);
      else known.push(read);
    };
    for (const node of walk(file.program)) {
      if (node.type === "AssignmentExpression" && isMember(node.left)) {
        const { left, right } = node;
        const name = propertyOf(left);
        add(left.object, () => (name == null ? this.entry(left.property, right) : { entries: [{ name, value: right }], whole: true }));
      } else if (isCall(node)) {
        const callee = bare(node.callee);
        const [first, second] = node.arguments;
        if (!isMember(callee) || first == null) continue;
        const method = propertyOf(callee);
        if ((method === "set" || method === "append") && second != null) add(callee.object, () => this.entry(first, second));
        else if (method === "assign") add(first, () => together(node.arguments.slice(1).map((part) => this.table(part))));
      }
    }
    return found;
  }

  private entry(key: Node, value: Node): Table {
    const names = this.names(key)?.values;
    return names == null ? NO_TABLE : { entries: names.map((name) => ({ name, value })), whole: true };
  }

  private readWrittenTable(node: Node): Table {
    const found = this.resolve(node);
    if (found?.kind !== "code") {
      const given = [...this.given(node), this.default(node)].filter((value) => value != null);
      return given.length === 0 ? NO_TABLE : together(given.map((value) => this.table(value)));
    }
    const value = this.plain(found.node);
    if (value.type === "ObjectExpression") {
      return together(value.properties.map((part) => {
        if (part.type === "SpreadElement") return this.table(part.argument);
        const content = part.type === "ObjectProperty" ? part.value : part;
        const name = nameOfKey(part.key);
        if (part.computed) return this.entry(part.key, content);
        return { entries: name == null ? [] : [{ name, value: content }], whole: true };
      }));
    }
    if (value.type === "ArrayExpression") {
      // `[["Content-Type", "application/json"]]`, as `new Headers(...)` takes it.
      return together(value.elements.map((element) => {
        const [key, content] = element?.type === "ArrayExpression" ? element.elements : [];
        return key == null || content == null ? NO_TABLE : this.entry(key, content);
      }));
    }
    if (value.type === "ConditionalExpression") return together([value.consequent, value.alternate].map((part) => this.table(part)));
    if (value.type === "LogicalExpression") return together([value.left, value.right].map((part) => this.table(part)));
    if (isCall(value)) {
      const maker = this.function(value.callee);
      if (maker != null) return together(returnedValues(maker).map((answer) => this.table(answer)));
      const name = this.outside(value.callee) ?? "";
      if (name === `${GLOBAL}.Object.assign`) return together(value.arguments.map((part) => this.table(part)));
      if (/(?:^|\.)(?:(?:Axios)?Headers|Map)$/u.test(name)) return this.table(argumentOf(value, 0));
    }
    return NO_TABLE;
  }

  /** The value of an option, for the place among the arguments where a call gives them. */
  option(call: Call, place: number, ...names: readonly string[]): Node | undefined {
    const found = this.options(call, place).entries.findLast(({ name }) => names.includes(name));
    return found == null || isNothing(found.value) ? undefined : found.value;
  }

  /** The options of a call. Not `whole` when it may give more than can be read. */
  options(call: Call, place: number): Table {
    const given = call.arguments.slice(0, place + 1);
    return given.some((argument) => argument.type === "SpreadElement") ? NO_TABLE : this.table(given[place]);
  }

  /** Every place where the code has exactly this text in quotes. */
  mentions(text: string): readonly Node[] {
    if (this.mentioned == null) {
      this.mentioned = new Map();
      for (const file of this.files) {
        for (const node of walk(file.program)) {
          if (node.type !== "StringLiteral") continue;
          const known = this.mentioned.get(node.value);
          if (known == null) this.mentioned.set(node.value, [node]);
          else known.push(node);
        }
      }
    }
    return this.mentioned.get(text) ?? [];
  }
}

const STANDARD_METHODS = new Set([
  "add", "at", "catch", "concat", "endsWith", "entries", "every", "filter", "finally", "find", "findIndex", "flatMap", "forEach",
  "get", "has", "includes", "indexOf", "join", "keys", "map", "match", "padStart", "push", "reduce", "replace", "slice",
  "set", "some", "sort", "split", "startsWith", "test", "then", "toFixed", "toISOString", "toLowerCase", "toString",
  "toUpperCase", "trim", "unshift", "values"
]);

function isNoValue(type: Node): boolean {
  return type.type === "TSUndefinedKeyword" || type.type === "TSNullKeyword";
}

/** Whether a full name is of the language, or of Node. */
export function isStandardName(name: string): boolean {
  const [root = ""] = name.split(".");
  return root === GLOBAL || BUILT_IN.has(root);
}

/** Tells a variable from others of the same name. */
export function variableOf(name: t.Identifier): string {
  const scope = fileOf(name).scopeOf(name).owner(name.name);
  return `${String(scope?.id ?? "global")}.${name.name}`;
}

/** The full name of a part of something. A default export has the name of its module. */
function nameIn(owner: string, name: string): string {
  return name === "default" ? owner : `${owner}.${name}`;
}

/** The last value that an object in the code gives to a name. */
export function valueIn(table: t.ObjectExpression, name: string): Node | undefined {
  const found = table.properties.findLast((part) => (
    part.type !== "SpreadElement" && !part.computed && nameOfKey(part.key) === name
  ));
  return found?.type === "ObjectProperty" ? found.value : found?.type === "ObjectMethod" ? found : undefined;
}

function enumMembers(node: t.TSEnumDeclaration): readonly t.TSEnumMember[] {
  return node.body.members;
}

/** A key as a text of its own: `charge` in `{ charge: handler }` is "charge". */
function textNode(key: Node): Node | undefined {
  if (key.type !== "Identifier") return key.type === "StringLiteral" ? key : undefined;
  let text = keyTexts.get(key);
  if (text == null) keyTexts.set(key, text = { ...key, type: "StringLiteral", value: key.name } as unknown as t.StringLiteral);
  return text;
}
const keyTexts = new WeakMap<Node, t.StringLiteral>();

/** The constructor of a class. */
export function constructorOf(node: ClassNode): FunctionNode | undefined {
  return node.body.body.find((member) => member.type === "ClassMethod" && member.kind === "constructor") as
    FunctionNode | undefined;
}

function unsure(names: Names | undefined): Names | undefined {
  return names == null ? undefined : { values: names.values, sure: false };
}

/** The texts of several expressions, of which the code uses one. */
export function either(parts: readonly (Names | undefined)[]): Names | undefined {
  if (parts.length === 0 || !parts.every((part) => part != null)) return undefined;
  return { values: [...new Set(parts.flatMap(({ values }) => values))], sure: parts.every(({ sure }) => sure) };
}

/**
 * The entries of several tables. One that comes back is kept once, where it is last: the last entry
 * with a name is the one that holds.
 */
export function together(tables: readonly Table[]): Table {
  const entries = new Set(tables.flatMap((table) => table.entries).reverse());
  return { entries: [...entries].reverse(), whole: tables.every(({ whole }) => whole) };
}

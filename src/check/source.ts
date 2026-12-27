/** Files that are read but never run, and the names in them. */
import { parse, type ParserPlugin } from "@babel/parser";
import type * as t from "@babel/types";
import {
  bare, childrenOf, defaultOf, isClass, isCode, isFunction, isMember, isName, nameOfKey, parameterOf, propertyOf, startOf, walk,
  type Call, type ClassNode, type FunctionNode, type Node
} from "./syntax.js";

/** What a name stands for. */
export type Binding =
  /** A value that the code writes out. */
  | { readonly kind: "value"; readonly node: Node }
  /** A part of a value: `id` in `const { id } = order`. */
  | { readonly kind: "part"; readonly of: Node; readonly name: string }
  /** What a loop takes from a list, or the first or second of its entries. */
  | { readonly kind: "item"; readonly of: Node; readonly path: readonly string[] }
  /** What the caller of a function gives, or a part of that. */
  | {
    readonly kind: "parameter";
    readonly function: FunctionNode;
    readonly place: number;
    readonly path: readonly string[];
    readonly node: Node;
  }
  /** Something of another module. Without a name it is all of it. */
  | { readonly kind: "import"; readonly module: string; readonly name?: string }
  /** A value that only running the code would tell. */
  | { readonly kind: "unknown" };

/** What the name of a type stands for. */
export type NamedType = { readonly kind: "type"; readonly node: Node } | Extract<Binding, { kind: "import" }>;

/** A name that got a value at a place in the text. */
export interface Bound {
  readonly at: number;
  readonly binding: Binding;
}

/** A part of the code with names of its own. */
export class Scope {
  readonly names = new Map<string, Bound[]>();
  /** What `type Name = ...` and imports of types stand for. */
  readonly types = new Map<string, NamedType>();
  /** The types in `const name: Type`. */
  readonly typesOfNames = new Map<string, Node>();

  constructor(
    readonly node: Node,
    readonly file: SourceFile,
    readonly parent?: Scope,
    /** The number that tells it from other scopes. */
    readonly id: number = nextScope()
  ) {}

  bind(name: string, at: number, binding: Binding): void {
    const known = this.names.get(name);
    if (known == null) this.names.set(name, [{ at, binding }]);
    else known.push({ at, binding });
  }

  /** Say that there is a name, before anything gives it a value. */
  declare(name: string): void {
    if (!this.names.has(name)) this.names.set(name, []);
  }

  /** The scope that has a name. */
  owner(name: string): Scope | undefined {
    if (this.names.has(name)) return this;
    let scope = this.parent;
    while (scope != null && !scope.names.has(name)) scope = scope.parent;
    return scope;
  }

  /** The function that this is in, or the file. */
  get function(): Node {
    return this.parent == null || isFunction(this.node) ? this.node : this.parent.function;
  }
}

let scopes = 0;
const nextScope = (): number => scopes++;

/** One file, parsed. */
export class SourceFile {
  readonly calls: Call[] = [];
  readonly objects: t.ObjectExpression[] = [];
  readonly classes: ClassNode[] = [];
  /** The comments for this checker, by line. */
  readonly comments = new Map<number, string>();
  /** What the file exports, and what that is. */
  readonly exports = new Map<string, Bound>();
  readonly exportedTypes = new Map<string, string>();
  /** The modules of `export * from "module"`. */
  readonly passedOn: string[] = [];
  readonly scope: Scope;
  /** Whether it uses this SDK. */
  readonly usesSdk: boolean;
  private readonly parents = new WeakMap<Node, Node>();
  private readonly scopes = new Map<Node, Scope>();
  private readonly members = new WeakMap<ClassNode, Map<string, Bound[]>>();

  constructor(
    /** The full path. */
    readonly path: string,
    /** The path as it is shown. */
    readonly label: string,
    readonly text: string,
    readonly program: t.Program,
    comments: readonly t.Comment[]
  ) {
    for (const comment of comments) {
      const found = /(?:^|\s|\*)flow:\s*([^\n]*)/u.exec(comment.value);
      const words = found?.[1]?.replace(/\*+$/u, "").split("//")[0]?.trim();
      if (words != null && comment.loc != null) this.comments.set(comment.loc.start.line, words);
    }
    this.scope = this.scopeFor(program);
    new Binder(this).bind();
    this.usesSdk = text.includes(SDK);
  }

  /** What a node is in. */
  parent(node: Node): Node | undefined {
    return this.parents.get(node);
  }

  /** What a node is in, nearest first. */
  *around(node: Node): Generator<Node, void, undefined> {
    for (let parent = this.parents.get(node); parent != null; parent = this.parents.get(parent)) yield parent;
  }

  /** The scope that the names of a node belong to. */
  scopeOf(node: Node): Scope {
    for (const part of this.around(node)) {
      const scope = this.scopes.get(part);
      if (scope != null) return scope;
    }
    return this.scope;
  }

  /** The scope that a function makes. */
  innerScope(node: Node): Scope {
    return this.scopes.get(node) ?? this.scope;
  }

  /** The class that `this` at a node is an object of. */
  classAround(node: Node): ClassNode | undefined {
    for (const part of this.around(node)) {
      if (isClass(part)) return part;
      if (part.type === "FunctionExpression" || part.type === "FunctionDeclaration" || part.type === "ObjectMethod") {
        return undefined;
      }
    }
    return undefined;
  }

  /** The methods and fields of a class. */
  membersOf(node: ClassNode): Map<string, Bound[]> {
    let known = this.members.get(node);
    if (known == null) this.members.set(node, known = new Map<string, Bound[]>());
    return known;
  }

  /** The code of a node as it is written, on one line. */
  code(node: Node): string {
    return this.text.slice(node.start ?? 0, node.end ?? 0).replace(/\s*\n\s*/gu, " ");
  }

  /** @internal Note what a node is in. */
  put(node: Node, parent: Node): void {
    this.parents.set(node, parent);
    filesOfNodes.set(node, this);
  }

  /** @internal Make a scope for a node. */
  scopeFor(node: Node, parent?: Scope): Scope {
    const scope = new Scope(node, this, parent);
    this.scopes.set(node, scope);
    filesOfNodes.set(node, this);
    return scope;
  }
}

/** The package of this SDK. */
export const SDK = "@ferricstore/ferricstore";

const filesOfNodes = new WeakMap<Node, SourceFile>();

/** The file that a node is in. */
export function fileOf(node: Node): SourceFile {
  const file = filesOfNodes.get(node);
  if (file == null) throw new Error("this code is in no file");
  return file;
}

/** Parse a file. Throws a `SyntaxError` for code that is no JavaScript or TypeScript. */
export function parseFile(path: string, label: string, text: string): SourceFile {
  const plugins: ParserPlugin[] = ["decorators-legacy"];
  if (/\.[cm]?ts$/u.test(path)) plugins.push("typescript");
  else if (path.endsWith(".tsx")) plugins.push("typescript", "jsx");
  else plugins.push("jsx");
  const parsed = parse(text, {
    allowAwaitOutsideFunction: true,
    allowImportExportEverywhere: true,
    allowReturnOutsideFunction: true,
    allowSuperOutsideMethod: true,
    allowUndeclaredExports: true,
    attachComment: false,
    plugins,
    sourceType: path.endsWith(".cjs") || path.endsWith(".cts") ? "script" : "unambiguous"
  });
  return new SourceFile(path, label, text, parsed.program, parsed.comments ?? []);
}

const MAKES_A_SCOPE = new Set<Node["type"]>([
  "BlockStatement", "ForStatement", "StaticBlock", "SwitchStatement",
  "TSModuleBlock"
]);

/** Fills the scopes of a file, and lists its calls, objects and classes. */
class Binder {
  constructor(private readonly file: SourceFile) {}

  bind(): void {
    // A stack, because a chain of a thousand calls is nested a thousand times.
    const waiting: [node: Node, scope: Scope][] = [[this.file.program, this.file.scope]];
    const assignments: [node: t.AssignmentExpression, scope: Scope][] = [];
    for (let next = waiting.pop(); next != null; next = waiting.pop()) {
      const [node, scope] = next;
      if (node.type === "AssignmentExpression") assignments.push([node, scope]);
      const inner = this.visit(node, scope);
      for (const child of childrenOf(node).toReversed()) {
        this.file.put(child, node);
        waiting.push([child, inner]);
      }
    }
    // Only now every name is declared, also those of functions further down.
    for (const [node, scope] of assignments) this.assign(node, scope);
    for (const found of [...scopesOf(this.file, this.file.program)]) {
      for (const values of found.names.values()) values.sort((one, other) => one.at - other.at);
    }
  }

  private visit(node: Node, scope: Scope): Scope {
    if (isFunction(node)) return this.function(node, scope);
    switch (node.type) {
      case "ClassDeclaration":
      case "ClassExpression":
        this.class(node, scope);
        break;
      case "CallExpression":
      case "NewExpression":
      case "OptionalCallExpression":
        this.file.calls.push(node);
        break;
      case "ObjectExpression":
        this.file.objects.push(node);
        break;
      case "VariableDeclaration":
        this.variables(node, scope);
        break;
      case "ForInStatement":
      case "ForOfStatement": {
        const inner = this.file.scopeFor(node, scope);
        if (node.left.type === "VariableDeclaration") {
          const target = node.left.declarations[0]?.id;
          if (target != null) this.item(target, node, inner);
        }
        return inner;
      }
      case "CatchClause": {
        const inner = this.file.scopeFor(node, scope);
        if (node.param != null) this.pattern(node.param, inner, () => ({ kind: "unknown" }));
        return inner;
      }
      case "UpdateExpression":
        if (isName(node.argument)) this.unknown(node.argument, scope);
        break;
      case "ImportDeclaration":
        this.import(node, scope);
        break;
      case "TSImportEqualsDeclaration":
        if (node.moduleReference.type === "TSExternalModuleReference") {
          this.name(node.id, scope, { kind: "import", module: node.moduleReference.expression.value });
        }
        break;
      case "ExportAllDeclaration":
        this.file.passedOn.push(node.source.value);
        break;
      case "ExportDefaultDeclaration":
        if (isCode(node.declaration)) this.export("default", node, { kind: "value", node: node.declaration });
        break;
      case "TSExportAssignment":
        this.export("default", node, { kind: "value", node: node.expression });
        break;
      case "ExportNamedDeclaration":
        this.exported(node);
        break;
      case "TSEnumDeclaration":
        this.name(node.id, scope, { kind: "value", node });
        break;
      case "BlockStatement": {
        const parent = this.file.parent(node);
        if (parent == null || !isFunction(parent)) break;
        this.types(node, scope);
        return scope;
      }
      default:
    }
    this.types(node, scope);
    return MAKES_A_SCOPE.has(node.type) ? this.file.scopeFor(node, scope) : scope;
  }

  private types(node: Node, scope: Scope): void {
    if (!("body" in node) || !Array.isArray(node.body)) return;
    for (const statement of node.body as Node[]) {
      const declared = statement.type === "ExportNamedDeclaration" ? statement.declaration : statement;
      if (declared?.type !== "TSTypeAliasDeclaration" && declared?.type !== "TSInterfaceDeclaration") continue;
      const type = declared.type === "TSTypeAliasDeclaration" ? declared.typeAnnotation : declared.body;
      scope.types.set(declared.id.name, { kind: "type", node: type });
      if (declared !== statement) this.file.exportedTypes.set(declared.id.name, declared.id.name);
    }
  }

  private name(id: t.Identifier, scope: Scope, binding: Binding): void {
    scope.bind(id.name, startOf(id), binding);
  }

  private unknown(id: t.Identifier, scope: Scope): void {
    (scope.owner(id.name) ?? scope).bind(id.name, startOf(id), { kind: "unknown" });
  }

  private function(node: FunctionNode, scope: Scope): Scope {
    if (node.type === "FunctionDeclaration" && node.id != null) this.name(node.id, scope, { kind: "value", node });
    const inner = this.file.scopeFor(node, scope);
    if (node.type === "FunctionExpression" && node.id != null) this.name(node.id, inner, { kind: "value", node });
    node.params.forEach((parameter, place) => {
      this.pattern(parameterOf(parameter), inner, (path) => (
        path.at(-1) === REST ? { kind: "unknown" } : { kind: "parameter", function: node, place, path, node: parameter }
      ));
    });
    return inner;
  }

  private class(node: ClassNode, scope: Scope): void {
    if (node.id != null) this.name(node.id, scope, { kind: "value", node });
    this.file.classes.push(node);
    const members = this.file.membersOf(node);
    const add = (name: string | undefined, at: Node, binding: Binding): void => {
      if (name == null) return;
      const known = members.get(name);
      if (known == null) members.set(name, [{ at: startOf(at), binding }]);
      else known.push({ at: startOf(at), binding });
    };
    for (const member of node.body.body) {
      if (member.type === "ClassMethod" || member.type === "ClassPrivateMethod") {
        if (member.kind === "constructor") {
          member.params.forEach((parameter, place) => {
            const target = parameterOf(parameter);
            if (parameter.type === "TSParameterProperty" && isName(target)) {
              add(target.name, parameter, { kind: "parameter", function: member, place, path: [], node: parameter });
            }
          });
        } else if (!("computed" in member) || !member.computed) {
          add(nameOfKey(member.key), member, { kind: "value", node: member });
        }
      } else if (member.type === "ClassProperty" || member.type === "ClassPrivateProperty") {
        if (member.value != null) add(nameOfKey(member.key), member, { kind: "value", node: member.value });
      }
    }
  }

  private variables(node: t.VariableDeclaration, scope: Scope): void {
    const parent = this.file.parent(node);
    const isInALoop = parent?.type === "ForOfStatement" || parent?.type === "ForInStatement";
    if (isInALoop && parent.left === node) return;
    let owner = scope;
    while (node.kind === "var" && owner.parent != null && !isFunction(owner.node)) owner = owner.parent;
    for (const { id, init } of node.declarations) {
      if (isName(id) && id.typeAnnotation?.type === "TSTypeAnnotation") {
        owner.typesOfNames.set(id.name, id.typeAnnotation.typeAnnotation);
      }
      if (init == null) {
        if (isName(id)) owner.declare(id.name);
        continue;
      }
      const module = requiredModule(init);
      this.pattern(id, owner, (path) => {
        const [name, ...more] = path;
        if (module != null && more.length === 0) return { kind: "import", module, ...(name == null ? {} : { name }) };
        return partOf(init, path);
      });
    }
  }

  private item(target: Node, loop: t.ForInStatement | t.ForOfStatement, scope: Scope): void {
    this.pattern(target, scope, (path) => (
      loop.type === "ForInStatement" || path.at(-1) === REST
        ? { kind: "unknown" }
        : { kind: "item", of: loop.right, path }
    ));
  }

  /** Binds the names in `{ id, order: { total } }` and `[first, second]`. */
  private pattern(
    target: Node,
    scope: Scope,
    binding: (path: readonly string[]) => Binding,
    path: readonly string[] = []
  ): void {
    switch (target.type) {
      case "Identifier":
        this.name(target, scope, binding(path));
        break;
      case "AssignmentPattern":
        this.pattern(target.left, scope, binding, path);
        break;
      case "ObjectPattern":
        for (const part of target.properties) {
          if (part.type === "RestElement") {
            this.pattern(part.argument, scope, binding, [...path, REST]);
            continue;
          }
          const name = part.computed ? undefined : nameOfKey(part.key);
          this.pattern(part.value, scope, binding, [...path, name ?? REST]);
        }
        break;
      case "ArrayPattern":
        target.elements.forEach((part, place) => {
          if (part?.type === "RestElement") this.pattern(part.argument, scope, binding, [...path, REST]);
          else if (part != null) this.pattern(part, scope, binding, [...path, String(place)]);
        });
        break;
      case "RestElement":
        this.pattern(target.argument, scope, binding, [...path, REST]);
        break;
      default:
    }
  }

  private assign(node: t.AssignmentExpression, scope: Scope): void {
    const target = bare(node.left);
    const isPlain = node.operator === "=";
    if (isMember(target)) {
      this.assignMember(target, node, isPlain);
      return;
    }
    this.pattern(target, new AssignedScope(scope), (path) => (isPlain ? partOf(node.right, path) : { kind: "unknown" }));
  }

  private assignMember(
    target: t.MemberExpression | t.OptionalMemberExpression, node: t.AssignmentExpression, isPlain: boolean
  ): void {
    const name = propertyOf(target);
    const owner = bare(target.object);
    const binding: Binding = isPlain ? { kind: "value", node: node.right } : { kind: "unknown" };
    if (name == null) return;
    if (owner.type === "ThisExpression") {
      const inside = this.file.classAround(node);
      if (inside == null) return;
      const members = this.file.membersOf(inside);
      members.set(name, [...members.get(name) ?? [], { at: startOf(node), binding }]);
    } else if (isName(owner, "exports") || (isMember(owner) && isModuleExports(owner))) {
      this.export(name, node, binding);
    } else if (isModuleExports(target)) {
      this.export("default", node, binding);
      if (node.right.type !== "ObjectExpression") return;
      for (const part of node.right.properties) {
        const key = part.type === "SpreadElement" || part.computed ? undefined : nameOfKey(part.key);
        if (key == null || part.type === "SpreadElement") continue;
        this.export(key, part, { kind: "value", node: part.type === "ObjectProperty" ? part.value : part });
      }
    }
  }

  private import(node: t.ImportDeclaration, scope: Scope): void {
    const module = node.source.value;
    for (const part of node.specifiers) {
      const name = part.type === "ImportDefaultSpecifier" ? "default"
        : part.type === "ImportSpecifier" ? nameOfKey(part.imported) : undefined;
      const binding = { kind: "import", module, ...(name == null ? {} : { name }) } as const;
      this.name(part.local, scope, binding);
      scope.types.set(part.local.name, binding);
    }
  }

  private export(name: string, at: Node, binding: Binding): void {
    this.file.exports.set(name, { at: startOf(at), binding });
  }

  private exported(node: t.ExportNamedDeclaration): void {
    const { declaration, source } = node;
    for (const part of node.specifiers) {
      const name = nameOfKey(part.exported);
      if (name == null) continue;
      if (source == null) {
        if (part.type !== "ExportSpecifier") continue;
        this.export(name, node, { kind: "value", node: part.local });
        this.file.exportedTypes.set(name, nameOfKey(part.local) ?? name);
      } else {
        const from = part.type === "ExportSpecifier" ? nameOfKey(part.local)
          : part.type === "ExportDefaultSpecifier" ? "default" : undefined;
        this.export(name, node, { kind: "import", module: source.value, ...(from == null ? {} : { name: from }) });
      }
    }
    if (declaration == null || !isCode(declaration)) return;
    const names = declaration.type === "VariableDeclaration"
      ? declaration.declarations.flatMap((each) => [...walk(each.id)].filter((part) => isName(part)))
      : "id" in declaration && isName(declaration.id) ? [declaration.id] : [];
    for (const id of names) this.export(id.name, node, { kind: "value", node: id });
  }
}

/** Stands in for a scope where a name may only get another value: it goes to the one that has the name. */
class AssignedScope extends Scope {
  constructor(private readonly inner: Scope) {
    super(inner.node, inner.file, inner.parent, inner.id);
  }

  override bind(name: string, at: number, binding: Binding): void {
    (this.inner.owner(name) ?? this.inner.file.scope).bind(name, at, binding);
  }
}

/** Marks the names after `...`. What they hold is not followed. */
const REST = "...";

function partOf(node: Node, path: readonly string[]): Binding {
  const [name, ...more] = path;
  if (name == null) return { kind: "value", node };
  if (more.length > 0 || name === REST) return { kind: "unknown" };
  return { kind: "part", of: node, name };
}

function* scopesOf(file: SourceFile, node: Node): Generator<Scope, void, undefined> {
  for (const part of walk(node)) {
    const scope = file.innerScope(part);
    if (scope.node === part) yield scope;
  }
}

const scopesOfFunctions = new WeakMap<Node, ReadonlySet<string>>();

/** The scopes with the variables of a function, without those of the functions in it. */
export function scopesIn(node: FunctionNode): ReadonlySet<string> {
  let found = scopesOfFunctions.get(node);
  if (found == null) {
    const own = [...scopesOf(fileOf(node), node)].filter((scope) => scope.function === node);
    scopesOfFunctions.set(node, found = new Set(own.map(({ id }) => String(id))));
  }
  return found;
}

function isModuleExports(node: Node): boolean {
  return isMember(node) && isName(node.object, "module") && propertyOf(node) === "exports";
}

/** The module of `require("module")` and `await import("module")`. */
export function requiredModule(node: Node): string | undefined {
  const call = bare(node);
  if (call.type === "ImportExpression") return call.source.type === "StringLiteral" ? call.source.value : undefined;
  if (call.type !== "CallExpression") return undefined;
  const isRequire = isName(call.callee, "require") || call.callee.type === "Import";
  const [module] = call.arguments;
  return isRequire && module?.type === "StringLiteral" ? module.value : undefined;
}

/** What a parameter is when nothing is given for it, also for a name in `{ key = "a" }`. */
export function defaultValue(binding: Extract<Binding, { kind: "parameter" }>): Node | undefined {
  let target: Node = binding.node;
  let value = defaultOf(target);
  for (const name of binding.path) {
    const pattern = parameterOf(target);
    if (pattern.type !== "ObjectPattern") return undefined;
    const part = pattern.properties.find((each) => (
      each.type === "ObjectProperty" && nameOfKey(each.key) === name
    ));
    if (part?.type !== "ObjectProperty") return undefined;
    target = part.value;
    value = defaultOf(target);
  }
  return value;
}

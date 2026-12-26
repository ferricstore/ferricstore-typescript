/** The parts of the syntax tree that the checker looks at. */
import type * as t from "@babel/types";

export type Node = t.Node;
export type FunctionNode =
  | t.ArrowFunctionExpression
  | t.ClassMethod
  | t.ClassPrivateMethod
  | t.FunctionDeclaration
  | t.FunctionExpression
  | t.ObjectMethod;
export type ClassNode = t.ClassDeclaration | t.ClassExpression;
export type Call = t.CallExpression | t.NewExpression | t.OptionalCallExpression;
export type Member = t.MemberExpression | t.OptionalMemberExpression;

/** Fields of a node that hold no code: places, comments and types. */
const NOT_CODE = new Set([
  "accessibility", "comments", "errors", "extra", "implements", "innerComments", "leadingComments", "loc", "predicate",
  "returnType", "superTypeParameters", "tokens", "trailingComments", "typeAnnotation", "typeArguments", "typeParameters"
]);
/** Syntax of TypeScript that is code all the same. */
const TYPED_CODE = new Set([
  "TSAsExpression", "TSEnumBody", "TSEnumDeclaration", "TSEnumMember", "TSExportAssignment", "TSInstantiationExpression",
  "TSModuleBlock", "TSModuleDeclaration", "TSNonNullExpression", "TSParameterProperty", "TSSatisfiesExpression",
  "TSTypeAssertion"
]);

const childrenOfNodes = new WeakMap<Node, readonly Node[]>();

function isNode(value: unknown): value is Node {
  return typeof value === "object" && value != null && typeof (value as { type?: unknown }).type === "string";
}

/** Whether this is code, and no type. */
export function isCode(node: Node): boolean {
  return !node.type.startsWith("TS") || TYPED_CODE.has(node.type);
}

/** What a node is made of, in the order of the text and without types. */
export function childrenOf(node: Node): readonly Node[] {
  const known = childrenOfNodes.get(node);
  if (known != null) return known;
  const children: Node[] = [];
  for (const [name, value] of Object.entries(node) as [string, unknown][]) {
    if (NOT_CODE.has(name)) continue;
    for (const part of Array.isArray(value) ? value as unknown[] : [value]) {
      if (isNode(part) && isCode(part)) children.push(part);
    }
  }
  children.sort((one, other) => startOf(one) - startOf(other));
  childrenOfNodes.set(node, children);
  return children;
}

/** A node and everything in it. */
export function* walk(node: Node): Generator<Node, void, undefined> {
  const waiting = [node];
  for (let current = waiting.pop(); current != null; current = waiting.pop()) {
    yield current;
    waiting.push(...childrenOf(current).toReversed());
  }
}

/** Everything in a node, without what is in the functions and classes in it. */
export function* walkHere(node: Node): Generator<Node, void, undefined> {
  const waiting = [...childrenOf(node)].reverse();
  for (let current = waiting.pop(); current != null; current = waiting.pop()) {
    yield current;
    if (!isFunction(current) && !isClass(current)) waiting.push(...childrenOf(current).toReversed());
  }
}

/** Where a node begins in the text. */
export function startOf(node: Node): number {
  return node.start ?? 0;
}

/** The line a node begins on. */
export function lineOf(node: Node): number {
  return node.loc?.start.line ?? 1;
}

/** The line a node ends on. */
export function lastLineOf(node: Node): number {
  return node.loc?.end.line ?? lineOf(node);
}

/** Whether this is a function, of whatever form. */
export function isFunction(node: Node | null | undefined): node is FunctionNode {
  switch (node?.type) {
    case "ArrowFunctionExpression":
    case "ClassMethod":
    case "ClassPrivateMethod":
    case "FunctionDeclaration":
    case "FunctionExpression":
    case "ObjectMethod":
      return true;
    default:
      return false;
  }
}

/** Whether this is a class. */
export function isClass(node: Node | null | undefined): node is ClassNode {
  return node?.type === "ClassDeclaration" || node?.type === "ClassExpression";
}

/** Whether this is a call, or `new`. */
export function isCall(node: Node | null | undefined): node is Call {
  return node?.type === "CallExpression" || node?.type === "OptionalCallExpression" || node?.type === "NewExpression";
}

/** Whether this is `a.b` or `a[b]`. */
export function isMember(node: Node | null | undefined): node is Member {
  return node?.type === "MemberExpression" || node?.type === "OptionalMemberExpression";
}

/** Whether this is a name. */
export function isName(node: Node | null | undefined, name?: string): node is t.Identifier {
  return node?.type === "Identifier" && (name == null || node.name === name);
}

/** The value itself, for `value as Type`, `value!`, `(value)` and `await value`. */
export function bare(node: Node): Node {
  let inner = node;
  for (;;) {
    switch (inner.type) {
      case "AwaitExpression":
        inner = inner.argument;
        break;
      case "ParenthesizedExpression":
      case "TSAsExpression":
      case "TSInstantiationExpression":
      case "TSNonNullExpression":
      case "TSSatisfiesExpression":
      case "TSTypeAssertion":
        inner = inner.expression;
        break;
      default:
        return inner;
    }
  }
}

/** The name in `object.name` and `object["name"]`. */
export function propertyOf(node: Member): string | undefined {
  const { property } = node;
  if (!node.computed) return nameOfKey(property);
  return property.type === "StringLiteral" || property.type === "NumericLiteral" ? String(property.value) : undefined;
}

/** The name that a key such as `state` or `"state"` stands for. */
export function nameOfKey(key: Node): string | undefined {
  switch (key.type) {
    case "Identifier":
      return key.name;
    case "NumericLiteral":
    case "StringLiteral":
      return String(key.value);
    case "PrivateName":
      return `#${key.id.name}`;
    default:
      return undefined;
  }
}

/** The name of the method that is called: `state` for `orders.state(...)`. */
export function methodOf(call: Call): string | undefined {
  const callee = bare(call.callee);
  return isMember(callee) ? propertyOf(callee) : undefined;
}

/** What a method is called on: `orders` for `orders.state(...)`. */
export function ownerOf(call: Call): Node | undefined {
  const callee = bare(call.callee);
  return isMember(callee) ? callee.object : undefined;
}

/** The value of an argument, when no `...values` before it can move its place. */
export function argumentOf(call: Call, place: number): Node | undefined {
  const given = call.arguments.slice(0, place + 1);
  return given.some((argument) => argument.type === "SpreadElement") ? undefined : given[place];
}

/** The parameter itself, for `name = "default"` and `private name`. */
export function parameterOf(parameter: Node): Node {
  if (parameter.type === "TSParameterProperty") return parameterOf(parameter.parameter);
  return parameter.type === "AssignmentPattern" ? parameter.left : parameter;
}

/** What a function is given when nothing is: the value after `=`. */
export function defaultOf(parameter: Node): Node | undefined {
  if (parameter.type === "TSParameterProperty") return defaultOf(parameter.parameter);
  return parameter.type === "AssignmentPattern" ? parameter.right : undefined;
}

/** What the `return` lines of a function return, or the value of `() => value`. */
export function returnedValues(node: FunctionNode): Node[] {
  if (node.body.type !== "BlockStatement") return [node.body];
  const found: Node[] = [];
  for (const part of walkHere(node.body)) {
    if (part.type === "ReturnStatement" && part.argument != null) found.push(part.argument);
  }
  return found;
}

/** Whether a value is left out, or written as `undefined` or `null`. */
export function isNothing(node: Node | null | undefined): boolean {
  if (node == null) return true;
  const value = bare(node);
  return value.type === "NullLiteral" || isName(value, "undefined") ||
    (value.type === "UnaryExpression" && value.operator === "void");
}

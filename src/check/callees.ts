/** Which function a call is for when that is not simply its name, and what gives plain data. */
import { isStandardName, type Project, type Typed } from "./names.js";
import { fileOf, SDK } from "./source.js";
import {
  argumentOf, bare, isCall, isClass, isFunction, isMember, isName, isNothing, methodOf, ownerOf, returnedValues,
  type Call, type FunctionNode, type Node
} from "./syntax.js";

/** One function that a call may be for, with what `bind` gives it already. */
export interface Callee {
  readonly node: Node;
  readonly given: readonly Node[];
}

/** What an expression may be. Not `whole` when it may be something else too. */
export interface Choices {
  readonly nodes: readonly Node[];
  readonly whole: boolean;
}

/** Packages that know nothing of workflows, so that what they return is a value. */
const KNOWN_PACKAGES = [
  SDK, "@anthropic-ai/sdk", "@aws-sdk", "@azure", "@google-cloud", "@nestjs/axios", "@prisma/client", "@sendgrid", "@slack",
  "axios", "cross-fetch", "date-fns", "dayjs", "got", "ioredis", "knex", "ky", "kysely", "luxon", "mongodb", "mongoose", "mysql2",
  "nanoid", "node-fetch", "nodemailer", "openai", "pg", "pino", "postgres", "postmark", "redis", "resend", "sharp", "stripe",
  "twilio", "undici", "uuid", "winston", "zod"
];
/** Names that each file of Node has, and that are not global. */
const OF_A_FILE = new Set(["__dirname", "__filename", "exports", "module", "require"]);
/** Types of the language that no object has: `Record<string, string>`. */
const TYPES_OF_DATA = new Set(["Partial", "Pick", "Readonly", "ReadonlyArray", "ReadonlyMap", "ReadonlySet", "Record", "Required"]);

/** Follows `RULES[kind](order)` and `decide.bind(null, limit)`. */
export class Callees {
  /** Each question is asked once. In a circle the answer is yes, so that the others decide. */
  private readonly data = new Map<object, boolean>();

  /** The handlers are all that get a context of this SDK. */
  constructor(private readonly project: Project, private readonly handlers: ReadonlySet<FunctionNode>) {}

  /** The functions that this may be. `undefined` when it is one function with a name, or nothing that can be read. */
  of(node: Node): { readonly callees: readonly Callee[]; readonly whole: boolean } | undefined {
    const found = this.choices(node);
    const callees = (found?.nodes ?? [node]).map((each) => this.bound(each));
    if (found == null && callees[0]?.node === node) return undefined;
    return { callees, whole: callees.length > 0 && (found?.whole ?? true) };
  }

  /** The function in `decide.bind(null, limit)`, and what that gives it. */
  private bound(node: Node): Callee {
    const found = this.project.code(node);
    const owner = isCall(found) && methodOf(found) === "bind" ? ownerOf(found) : undefined;
    if (!isCall(found) || owner == null) return { node, given: [] };
    return { node: owner, given: found.arguments.slice(1) };
  }

  /** What an expression may be, when the code chooses that: `RULES[kind] ?? other`. */
  choices(node: Node, seen = new Set<object>()): Choices | undefined {
    const parts = this.parts(node, seen);
    if (parts == null) return undefined;
    const inner = parts.nodes.map((part) => this.choices(part, seen) ?? { nodes: [part], whole: true });
    return { nodes: [...new Set(inner.flatMap(({ nodes }) => nodes))], whole: parts.whole && inner.every(({ whole }) => whole) };
  }

  private parts(node: Node, seen: Set<object>): Choices | undefined {
    const value = bare(node);
    const identity = this.project.identity(value);
    if (seen.has(identity)) return { nodes: [], whole: true }; // It is among the others.
    seen.add(identity);
    if (value.type === "ConditionalExpression") return { nodes: [value.consequent, value.alternate], whole: true };
    if (value.type === "LogicalExpression" && value.operator !== "&&") return { nodes: [value.left, value.right], whole: true };
    if (isName(value)) return this.held(value, seen);
    return this.taken(value) ?? (this.project.code(value) == null ? this.givenFor(value) : undefined);
  }

  /** What a name may be: each value that it gets. */
  private held(name: Extract<Node, { type: "Identifier" }>, seen: Set<object>): Choices | undefined {
    const bound = this.project.bindings(name)?.bound ?? [];
    const [first, ...others] = bound;
    if (first == null) return undefined;
    if (others.length > 0) {
      const nodes = bound.flatMap(({ binding }) => (binding.kind === "value" ? [binding.node] : []));
      return { nodes, whole: nodes.length === bound.length };
    }
    if (first.binding.kind === "value") return this.parts(first.binding.node, seen);
    const each = this.project.each(name);
    return each == null ? this.givenFor(name) : allOf(each);
  }

  /** What the calls of a function give for a parameter, or for a field that the constructor gets. */
  private givenFor(node: Node): Choices | undefined {
    return this.project.given(node).length === 0 ? undefined : { nodes: this.project.origins(node), whole: true };
  }

  /** What `NEXT[kind]` and `NEXT.get(kind)` may give, when the table is written in the code. */
  taken(node: Node): Choices | undefined {
    const value = bare(node);
    const isGet = isCall(value) && methodOf(value) === "get";
    if (!isGet && !(isMember(value) && value.computed)) return undefined;
    const owner = isMember(value) ? value.object : ownerOf(value);
    const key = isMember(value) ? value.property : argumentOf(value, 0);
    if (owner == null || key == null) return undefined;
    const list = this.project.code(owner);
    if (list?.type === "ArrayExpression") return isGet ? undefined : allOf(list.elements);
    if (isGet && !(isCall(list) && this.project.outside(list.callee) === "global.Map")) return undefined;
    const { entries, whole } = this.project.table(owner);
    if (entries.length === 0) return undefined;
    const name = this.project.text(key);
    if (name == null) return { nodes: entries.map((entry) => entry.value), whole };
    const found = entries.findLast((entry) => entry.name === name);
    return found == null ? undefined : { nodes: [found.value], whole: true };
  }

  /** Whether an expression is taken from a table that may not have it. */
  mayBeNothing(node: Node, steps = 0): boolean {
    const value = bare(node);
    const binding = isName(value) ? this.project.lookup(value) : undefined;
    if (binding?.kind === "value" && steps < MAX_STEPS) return this.mayBeNothing(binding.node, steps + 1);
    return this.taken(value) != null;
  }

  // Data

  /** Whether something is of the language or of Node, or of a package that knows no workflows. */
  isKnown(name: string): boolean {
    const [root, first] = name.split(".");
    if (root === "global") return first == null || first in globalThis || OF_A_FILE.has(first);
    return isStandardName(name) || KNOWN_PACKAGES.some((known) => (
      name === known || name.startsWith(`${known}.`) || name.startsWith(`${known}/`)
    ));
  }

  /** Whether a call that is not followed surely gives a value, and no outcome. */
  isPlain(call: Call): boolean {
    return call.type === "NewExpression" || this.givesData(call);
  }

  /** Whether this is data, or an object whose methods give data: `ctx.payload`. */
  isData(node: Node): boolean {
    const key = this.project.identity(node);
    const known = this.data.get(key);
    if (known != null) return known;
    this.data.set(key, true);
    const answer = this.readData(bare(node));
    this.data.set(key, answer);
    return answer;
  }

  private readData(value: Node): boolean {
    if (isNothing(value)) return false; // It gets its value later.
    switch (value.type) {
      case "ArrayExpression":
      case "BinaryExpression":
      case "ObjectExpression":
      case "TemplateLiteral":
      case "UnaryExpression":
      case "UpdateExpression":
        return true;
      case "ConditionalExpression":
        return this.isData(value.consequent) && this.isData(value.alternate);
      case "LogicalExpression":
        return this.isData(value.left) && this.isData(value.right);
      default:
    }
    if (value.type.endsWith("Literal")) return true;
    if (isCall(value)) return this.givesData(value);
    if (!isName(value) && !isMember(value)) return false;
    const found = this.project.resolve(value);
    if (found?.kind === "outside") return this.isKnown(found.name);
    if (found != null) return found.kind === "code" && found.node !== value && this.isData(found.node);
    const isTyped = this.isDataByType(value);
    if (isTyped != null) return isTyped;
    return isName(value) ? this.isNameOfData(value) : this.isGivenData(value) ?? this.isData(value.object);
  }

  private isNameOfData(name: Extract<Node, { type: "Identifier" }>): boolean {
    const binding = this.project.lookup(name);
    switch (binding?.kind) {
      case "item":
      case "part":
        return this.isData(binding.of);
      case "value":
        return this.isData(binding.node);
      case "parameter": {
        if (binding.place === 0 && this.handlers.has(binding.function)) return true;
        const given = this.isGivenData(name);
        if (given != null) return given;
        // `ctx.payload.items.map((item) => item.total())`.
        const call = fileOf(name).parent(binding.function);
        const owner = isCall(call) ? ownerOf(call) : undefined;
        return owner != null && this.isData(owner);
      }
      default:
        return false;
    }
  }

  private isGivenData(node: Node): boolean | undefined {
    if (this.project.given(node).length === 0) return undefined;
    return this.project.origins(node, (each) => this.isDataByType(each) != null).every((each) => this.isData(each));
  }

  private isDataByType(node: Node): boolean | undefined {
    const type = this.project.typeOf(node);
    return type == null ? undefined : this.isTypeOfData(type);
  }

  private givesData(call: Call): boolean {
    const found = this.project.resolve(call.callee);
    if (found?.kind === "outside") return this.isKnown(found.name);
    if (found?.kind === "code") {
      if (isClass(found.node)) return found.node.superClass == null;
      if (isFunction(found.node)) return returnedValues(found.node).every((answer) => this.isData(answer));
    }
    const owner = ownerOf(call);
    return owner != null && this.isData(owner);
  }

  /** The same, by its type. `undefined` when that says nothing. */
  private isTypeOfData(type: Typed, steps = 0): boolean | undefined {
    const outside = this.project.outsideOfType(type);
    if (outside != null) return this.isKnown(outside);
    const { type: node, file } = type;
    switch (node.type) {
      case "TSAnyKeyword":
      case "TSUnknownKeyword":
        return undefined;
      case "TSFunctionType":
        return false;
      case "TSUnionType": {
        const parts = node.types.map((part) => this.isTypeOfData({ type: part, file }, steps + 1));
        return parts.includes(undefined) ? undefined : parts.every((part) => part === true);
      }
      case "TSInterfaceBody":
      case "TSTypeLiteral": {
        const members = node.type === "TSTypeLiteral" ? node.members : node.body;
        return members.every((member) => (
          member.type !== "TSMethodSignature" && (
            member.type !== "TSPropertySignature" || member.typeAnnotation?.typeAnnotation.type !== "TSFunctionType"
          )
        ));
      }
      case "TSTypeReference": {
        const named = steps > MAX_STEPS ? undefined : this.project.typeNamed(type);
        if (named != null) return this.isTypeOfData(named, steps + 1);
        return isName(node.typeName) && (TYPES_OF_DATA.has(node.typeName.name) || node.typeName.name in globalThis);
      }
      default:
        return true;
    }
  }
}

const MAX_STEPS = 25;

function allOf(nodes: readonly (Node | null | undefined)[]): Choices {
  const found = nodes.filter((node) => node != null && node.type !== "SpreadElement");
  return { nodes: found.filter((node) => node != null), whole: found.length === nodes.length };
}

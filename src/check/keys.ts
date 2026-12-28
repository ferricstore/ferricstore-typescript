/** Idempotency keys: whether a call gets one, and whether it is the same in the next run. */
import type * as t from "@babel/types";
import type { Entry, Project } from "./names.js";
import type { Context } from "./reading.js";
import { fileOf, type Binding } from "./source.js";
import {
  argumentOf, bare, childrenOf, isCall, isFunction, isMember, isName, propertyOf, returnedValues, type Call,
  type FunctionNode, type Node
} from "./syntax.js";

const KEY = /idempoten|paypal-request-id/iu;
/** Names that one service takes for a key, and that another only writes to its log. */
const PERHAPS_A_KEY = /request.?id|dedup|nonce|client.?token/iu;
/** Where a call gives what goes with a request. */
const PARTS = /^(?:body|config|data|headers|json|options)$/u;
/** Parts that hold the key when there is one. The rest is what the service is told to do. */
const HOLDS_THE_KEY = /^(?:config|headers|options)$/u;
/** What is another one each time that it is asked for. */
const CHANGES = new RegExp([
  String.raw`^(?:(?:global\.)?crypto\.(?:webcrypto\.)?(?:getRandomValues|pseudoRandomBytes|random(?:Bytes|Int|UUID))`,
  String.raw`uuid\.v(?:1|4|6|7)`,
  String.raw`(?:nanoid|nanoid\/non-secure)\.(?:nanoid|customAlphabet\(\))`,
  String.raw`ulid(?:x)?\.(?:ulid|monotonicFactory\(\))`,
  String.raw`@paralleldrive\/cuid2\.(?:createId|init\(\))`,
  String.raw`global\.Math\.random`,
  String.raw`global\.Date\.now`,
  String.raw`(?:global|perf_hooks)\.performance\.now`,
  String.raw`(?:global\.process|process)\.hrtime(?:\.bigint)?)$`
].join("|"), "u");
/** Fields of the context that are different when the same handler runs again. */
const CHANGING_FIELDS = new Set(["fencingToken", "leaseToken", "version"]);
/** A chain of names this long is not followed to its end. */
const MAX_STEPS = 50;

/** Whether something with this name is an idempotency key. */
export function namesAKey(name: string): boolean {
  return KEY.test(name);
}

/** Finds the keys in the arguments of calls. */
export class Keys {
  private readonly fullNames = new Map<Node, string | undefined>();

  constructor(private readonly project: Project) {}

  /**
   * Whether a call gets a key, or gets something that nobody can look into. `place` is where its
   * options are among the arguments.
   */
  mayBeGiven(call: Call, place: number): boolean {
    if (call.arguments.some((argument) => argument.type === "SpreadElement")) return true;
    if (!this.project.options(call, place).whole) return true;
    const entries = this.entries(call);
    // The key would be among the headers or options. A body often cannot be read.
    if (entries.some(({ name, value }) => HOLDS_THE_KEY.test(name) && !this.project.table(value).whole)) return true;
    return entries.some(({ name }) => namesAKey(name) || PERHAPS_A_KEY.test(name));
  }

  /** What makes the key of a call another one in the next run, such as `randomUUID()`. */
  whatChanges(call: Call, context: Context | undefined): Node | undefined {
    for (const key of this.keysOf(call)) {
      const found = this.changingPart(key, context);
      if (found != null) return found;
    }
    return undefined;
  }

  /** What the arguments of a call hold, also in its headers and options. */
  private entries(call: Call): Entry[] {
    const found: Entry[] = [];
    for (const argument of call.arguments) {
      for (const entry of this.project.table(argument).entries) {
        found.push(entry);
        if (PARTS.test(entry.name)) found.push(...this.project.table(this.content(entry.value)).entries);
      }
    }
    return found;
  }

  /** The value in `JSON.stringify(value)`. */
  private content(node: Node): Node {
    const value = this.project.code(node) ?? node;
    const isText = isCall(value) && this.project.outside(value.callee) === "global.JSON.stringify";
    return (isText ? argumentOf(value, 0) : undefined) ?? node;
  }

  private *keysOf(call: Call): Generator<Node, void, undefined> {
    const here = functionAround(call);
    for (const { name, value } of this.entries(call)) {
      // What a caller made is told at the call that it is made for.
      if (namesAKey(name) && functionAround(value) === here) yield value;
    }
    const called = this.project.function(call.callee);
    for (const [name, binding] of called == null ? [] : parametersOf(called)) {
      const value = namesAKey(name) ? this.project.givenFor(binding, call) : undefined;
      if (value != null) yield value;
    }
  }

  private changingPart(key: Node, context: Context | undefined): Node | undefined {
    const waiting = [key];
    const seen = new Set<Node>();
    for (let node = waiting.pop(); node != null; node = waiting.pop()) {
      const value = bare(node);
      if (seen.has(value) || isFunction(value)) continue;
      seen.add(value);
      const field = this.contextField(value, context);
      if (field != null) {
        // `ctx.step` and `ctx.value` give what is stored.
        if (CHANGING_FIELDS.has(field)) return value;
        continue;
      }
      if (isCall(value)) {
        if (this.isAnotherOneEachTime(value)) return value;
        const own = this.project.function(value.callee);
        const callee = bare(value.callee);
        waiting.push(...[...(own == null ? [] : returnedValues(own)), ...(isMember(callee) ? [callee.object] : []), ...value.arguments].reverse());
      } else if (isName(value) || isMember(value)) {
        const found = this.project.code(value);
        if (found != null && found !== value) waiting.push(found);
        else if (isMember(value)) waiting.push(...(value.computed ? [value.property, value.object] : [value.object]));
        else waiting.push(...this.wholeOf(value));
      } else if (value.type === "ObjectProperty") {
        waiting.push(value.value);
      } else {
        waiting.push(...childrenOf(value).toReversed());
      }
    }
    return undefined;
  }

  /** What a name is a part of: `order` for `const { id } = order`. */
  private wholeOf(name: t.Identifier): Node[] {
    const binding = this.project.lookup(name);
    return binding?.kind === "part" ? [binding.of] : [];
  }

  private isAnotherOneEachTime(call: Call): boolean {
    const name = this.fullName(call.callee) ?? "";
    if (name === "global.Date") return call.type !== "NewExpression" || call.arguments.length === 0;
    return CHANGES.test(name);
  }

  /** The field of the context that an expression reads: `id` for `ctx.id`. */
  private contextField(node: Node, context: Context | undefined): string | undefined {
    let value = node;
    let field = "";
    for (let steps = 0; steps < MAX_STEPS; steps += 1) {
      if (isCall(value)) value = bare(value.callee);
      else if (isMember(value)) {
        field = propertyOf(value) ?? "";
        value = bare(value.object);
      } else break;
    }
    if (!isName(value)) return undefined;
    if (value.name === context?.name) return field;
    const binding = this.project.lookup(value);
    if (binding?.kind === "part") {
      const owner = bare(binding.of);
      return isName(owner) && owner.name === context?.name ? binding.name : undefined;
    }
    // `async ({ id, leaseToken }) => ...`
    const last = binding?.kind === "parameter" && binding.place === 0 ? binding.path.at(-1) : undefined;
    return last === "leaseToken" || last === "fencingToken" ? last : undefined;
  }

  // Names

  /** The name of a function in another package: `stripe().paymentIntents.create`. */
  fullName(node: Node, steps = 0): string | undefined {
    const value = bare(node);
    if (!this.fullNames.has(value)) {
      this.fullNames.set(value, undefined); // The answer while it is looked for: names may lead in a circle.
      if (steps < MAX_STEPS) this.fullNames.set(value, this.readFullName(value, steps + 1));
    }
    return this.fullNames.get(value);
  }

  private readFullName(value: Node, steps: number): string | undefined {
    const found = this.project.resolve(value);
    if (found?.kind === "outside") return found.name;
    if (isCall(value)) {
      const name = this.fullName(value.callee, steps);
      if (name != null) return `${name}()`;
      const maker = this.project.function(value.callee);
      const made = new Set((maker == null ? [] : returnedValues(maker)).map((answer) => this.fullName(answer, steps)));
      return made.size === 1 ? [...made][0] : undefined;
    }
    if (!isName(value) && !isMember(value)) return undefined;
    if (found?.kind === "code" && found.node !== value) return this.fullName(found.node, steps);
    const typeName = this.project.outsideTypeOf(value);
    if (typeName != null) return `${typeName}()`;
    const origins = this.project.origins(value, (each) => this.project.outsideTypeOf(each) != null);
    const given = new Set(origins.map((each) => this.fullName(each, steps)));
    const [first] = given;
    if (given.size === 1 && first != null) return first;
    const name = isMember(value) ? propertyOf(value) : undefined;
    const owner = isMember(value) && name != null ? this.fullName(value.object, steps) : undefined;
    return owner == null || name == null ? undefined : `${owner}.${name}`;
  }
}

/** The names that a function gives to what it gets. */
export function parametersOf(node: FunctionNode): [name: string, binding: Extract<Binding, { kind: "parameter" }>][] {
  return [...fileOf(node).innerScope(node).names].flatMap(([name, bound]) => {
    const binding = bound[0]?.binding;
    return binding?.kind === "parameter" && binding.function === node
      ? [[binding.path.at(-1) ?? name, binding] as [string, typeof binding]] : [];
  });
}

function functionAround(node: Node): Node {
  return fileOf(node).scopeOf(node).function;
}

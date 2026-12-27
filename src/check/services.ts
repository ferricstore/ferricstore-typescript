/**
 * Calls to other systems that do something each time they are made.
 *
 * The list is short on purpose. A call that is not in it is not told about, unless it is for a
 * function of your own that makes such a call and offers an `idempotencyKey`.
 */
import { namesAKey, parametersOf, type Keys } from "./keys.js";
import type { Project } from "./names.js";
import { defaultValue } from "./source.js";
import { argumentOf, isCall, isNothing, walk, type Call, type FunctionNode, type Node } from "./syntax.js";

const FETCH = /^(?:global\.fetch|undici\.(?:fetch|request)|node-fetch|cross-fetch(?:\.fetch)?)$/u;
const REQUEST = /^(?:(?:global|undici|node-fetch|cross-fetch)\.)Request$/u;
/** Clients whose `post` takes the address, the body and then the options. */
const AXIOS = /^(?:axios(?:\.(?:axios|create\(\)|AxiosInstance\(\)))?|@nestjs\/axios\.HttpService\(\))$/u;
/** Clients whose `post` takes the address and then the options. */
const GOT = /^(?:got(?:\.(?:got|extend\(\)|Got\(\)))?|ky(?:\.(?:create\(\)|extend\(\)|KyInstance\(\)))?)$/u;
const STRIPE = /^stripe(?:\.Stripe)?\(\)\.(?:.+\.)?\w+\.create$/u;
const RESEND = /^resend\.Resend\(\)\.(?:emails|batch)\.(?:create|send)$/u;
const MAIL = new RegExp([
  String.raw`^(?:nodemailer\.(?:createTransport|Transporter)\(\)\.sendMail`,
  String.raw`@sendgrid\/mail\.(?:MailService\(\)\.)?send(?:Multiple)?`,
  String.raw`@aws-sdk\/client-ses(?:v2)?\.SES(?:v2)?\(\)\.send\w*Email`,
  String.raw`postmark\.ServerClient\(\)\.sendEmail\w*)$`
].join("|"), "u");
/** The client of Amazon gets an object that says what it is to do. */
const AMAZON_MAIL = /^@aws-sdk\/client-ses(?:v2)?\.SES(?:v2)?Client\(\)\.send$/u;
const AMAZON_COMMAND = /^@aws-sdk\/client-ses(?:v2)?\.Send\w*EmailCommand\(\)$/u;
const MESSAGE = new RegExp([
  String.raw`^(?:twilio(?:\.Twilio)?\(\)\.(?:messages|calls)\.create`,
  String.raw`@slack\/web-api\.WebClient\(\)\.chat\.postMessage)$`
].join("|"), "u");
/** A second PUT or DELETE leaves everything as the first one did. */
const CHANGES_AGAIN = new Set(["PATCH", "POST"]);
const SAFE_TO_REPEAT = new Set(["DELETE", "GET", "HEAD", "OPTIONS", "PUT"]);
const REQUESTED: Pick<Service, "again" | "perhaps" | "takes"> = {
  takes: "headers: { \"Idempotency-Key\": KEY }", perhaps: true, again: "sends the request a second time"
};
const OPTION = "{ idempotencyKey: KEY } as the second argument";
const MAILED = "sends the mail a second time";

/** A call that does something each time. */
export interface Service {
  /** Where a key would be: for `fetch(new Request(...))` that is the `Request`. */
  readonly call: Call;
  /** Where its options are among the arguments. */
  readonly place: number;
  /** How to give it a key, with `KEY` in its place. Without it, it takes none. */
  readonly takes?: string;
  /** Whether only some of those that get the key look at it. */
  readonly perhaps?: boolean;
  readonly again: string;
}

/** Knows the calls, and whether they get a key. */
export class Services {
  /** Functions of your own, and whether they make a call of the list. */
  private readonly makers = new Map<Node, boolean>();

  constructor(private readonly project: Project, private readonly keys: Keys) {}

  /** The service that a call is for, when it gets no key. `undefined` when nobody can tell. */
  withoutAKey(call: Call): Service | undefined {
    const service = this.known(call) ?? this.own(call);
    if (service?.takes == null) return service;
    return this.keys.mayBeGiven(service.call, service.place) ? undefined : service;
  }

  private known(call: Call): Service | undefined {
    const name = this.keys.fullName(call.callee);
    if (name == null || call.type === "NewExpression") return undefined;
    if (STRIPE.test(name)) {
      const again = "makes a second one, because Stripe's library sends a new key with each call";
      return { call, place: 1, takes: OPTION, again };
    }
    if (RESEND.test(name)) return { call, place: 1, takes: OPTION, again: MAILED };
    if (MAIL.test(name)) return { call, place: 0, again: MAILED };
    if (MESSAGE.test(name)) return { call, place: 0, again: "sends the message a second time" };
    if (AMAZON_MAIL.test(name)) {
      const command = argumentOf(call, 0);
      const isMail = command != null && AMAZON_COMMAND.test(this.keys.fullName(command) ?? "");
      return isMail ? { call, place: 0, again: MAILED } : undefined;
    }
    return this.request(call, name);
  }

  /** A request that is a POST or a PATCH. */
  private request(call: Call, name: string): Service | undefined {
    const asked = this.requestOf(call, name);
    return asked != null && CHANGES_AGAIN.has(asked.method.toUpperCase())
      ? { call: asked.call, place: asked.place, ...REQUESTED } : undefined;
  }

  private requestOf(call: Call, name: string): { call: Call; place: number; method: string } | undefined {
    const withMethod = (from: Call, place: number): { call: Call; place: number; method: string } => ({
      call: from, place, method: this.text(this.project.option(from, place, "method"))
    });
    if (FETCH.test(name)) {
      const first = argumentOf(call, 0);
      const request = first == null ? undefined : this.project.code(first);
      const isRequest = isCall(request) && REQUEST.test(this.project.outside(request.callee) ?? "");
      return isRequest && call.arguments.length === 1 ? withMethod(request, 1) : withMethod(call, 1);
    }
    if (GOT.test(name)) return withMethod(call, 1);
    if (AXIOS.test(name)) return withMethod(call, call.arguments.length > 1 ? 1 : 0);
    const dot = name.lastIndexOf(".");
    const [owner, method] = [name.slice(0, dot), name.slice(dot + 1)];
    if (AXIOS.test(owner)) {
      return method === "request" ? withMethod(call, 0) : { call, place: 2, method: method.replace(/Form$/u, "") };
    }
    return GOT.test(owner) ? { call, place: 1, method } : undefined;
  }

  /** A function of your own that could be given a key for its call, and is not. */
  private own(call: Call): Service | undefined {
    const called = this.project.function(call.callee);
    if (called == null || call.arguments.some((argument) => SAFE_TO_REPEAT.has(this.text(argument).toUpperCase()))) {
      return undefined;
    }
    for (const [name, binding] of parametersOf(called)) {
      const again = "does the work a second time";
      if (namesAKey(name)) {
        if (this.project.givenFor(binding, call) != null || !isNothing(defaultValue(binding))) return undefined;
        const takes = binding.path.length === 0 ? `KEY as ${name}` : `${name}: KEY`;
        return this.makesAKnownCall(called) ? { call, place: binding.place, takes, again } : undefined;
      }
      // `options: { idempotencyKey?: string } = {}`
      const type = this.project.typeOf(binding.node.type === "AssignmentPattern" ? binding.node.left : binding.node);
      const fields = type == null || binding.path.length > 0 ? undefined : this.project.fieldsOf(type)?.fields;
      const key = fields?.map((field) => (field.key.type === "Identifier" ? field.key.name : "")).find(namesAKey);
      if (key != null) {
        return this.makesAKnownCall(called) ? { call, place: binding.place, takes: `${key}: KEY`, again } : undefined;
      }
    }
    return undefined;
  }

  private makesAKnownCall(node: FunctionNode): boolean {
    const known = this.makers.get(node);
    if (known != null) return known;
    this.makers.set(node, false); // The answer while it is looked for.
    const makes = [...walk(node)].some((part) => {
      if (!isCall(part)) return false;
      const called = this.known(part) == null ? this.project.function(part.callee) : undefined;
      return this.known(part) != null || (called != null && this.makesAKnownCall(called));
    });
    this.makers.set(node, makes);
    return makes;
  }

  private text(node: Node | undefined): string {
    return this.project.text(node) ?? "";
  }
}

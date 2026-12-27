/**
 * SQL texts in the code: what each statement changes, and whether a second time changes more.
 *
 * This is no SQL parser. It finds the few forms that matter here, and says nothing about the rest.
 */

/** One statement: what it does, and to which table. */
export interface Statement {
  readonly verb: string;
  readonly table: string;
  /** `balance = balance - 100`, when it changes a value by an amount. */
  readonly change?: string | undefined;
  /** A second time adds no second row. */
  readonly keepsOneRow: boolean;
  /** It keeps one row, and also tells whether that was new. */
  readonly savesAKey: boolean;
}

interface Token {
  readonly kind: string;
  readonly text: string;
  readonly start: number;
  readonly end: number;
  readonly depth: number;
}
type Tokens = readonly Token[];

const TOKEN = new RegExp([
  String.raw`(?<space>\s+|--[^\n]*|/\*[\s\S]*?\*/)`,
  String.raw`(?<text>'(?:[^']|'')*')`,
  String.raw`(?<quoted>"(?:[^"]|"")*"|\x60[^\x60]*\x60|\[[A-Za-z_]\w*\])`,
  String.raw`(?<name>[\p{L}_][\p{L}\p{N}_]*)`,
  String.raw`(?<number>\d+(?:\.\d+)?)`,
  String.raw`(?<sign>::|\|\||<>|!=|<=|>=)`,
  String.raw`(?<given>%\(\w+\)s|%s|[:$@]\w+|\?)`,
  String.raw`(?<other>[\s\S])`
].join("|"), "gu");
const VERBS = ["delete", "insert", "merge", "replace", "select", "update"];
/** What ends the list of changes after SET. */
const AFTER_SET = ["from", "limit", "order", "output", "returning", "where"];
const BY_AN_AMOUNT = new Set(["*", "+", "-", "/", "||"]);
const OR_ZERO = ["coalesce", "ifnull", "isnull", "nvl"];

/** Read the statements of a text. A text that is no SQL gives none. */
export function statementsOf(sql: string): Statement[] {
  return split(tokensOf(sql), ";").flatMap((tokens) => statement(sql, tokens) ?? []);
}

function tokensOf(sql: string): Token[] {
  const tokens: Token[] = [];
  let depth = 0;
  for (const match of sql.matchAll(TOKEN)) {
    const kind = Object.entries(match.groups ?? {}).find(([, text]) => text != null)?.[0] ?? "other";
    const [text] = match;
    if (kind === "space") continue;
    if (text === ")") depth = Math.max(depth - 1, 0);
    const clean = kind === "quoted" ? text.slice(1, -1) : text;
    tokens.push({ kind, text: clean.toLowerCase(), start: match.index, end: match.index + text.length, depth });
    if (text === "(") depth += 1;
  }
  return tokens;
}

const isWord = (token: Token | undefined, words: readonly string[]): boolean => (
  token?.kind === "name" && words.includes(token.text)
);
const isName = (token: Token | undefined): boolean => token?.kind === "name" || token?.kind === "quoted";

/** The parts between these signs, without those in brackets. */
function split(tokens: Tokens, sign: string): Token[][] {
  const parts: Token[][] = [[]];
  for (const token of tokens) {
    if (token.text === sign && token.kind === "other" && token.depth === 0) parts.push([]);
    else parts.at(-1)?.push(token);
  }
  return parts;
}

function statement(sql: string, tokens: Tokens): Statement | undefined {
  if (!isWord(tokens[0], ["with", ...VERBS])) return undefined;
  const first = find(tokens, VERBS);
  const verb = tokens[first]?.text;
  if (verb == null) return undefined;
  const rest = tokens.slice(first + 1);
  const found = verb === "insert" || verb === "replace" ? insert(sql, verb, rest)
    : verb === "update" ? update(sql, rest)
      : verb === "select" ? select(rest) : undefined;
  if (found != null && has(tokens.slice(0, first), ["do", "nothing"])) {
    // `WITH new AS (INSERT ... DO NOTHING RETURNING key) UPDATE ...` checks by itself.
    return { verb, table: found.table, keepsOneRow: true, savesAKey: false };
  }
  return found;
}

function insert(sql: string, verb: string, rest: Tokens): Statement | undefined {
  const into = find(rest, ["into"]);
  // Between them: OR IGNORE, IGNORE, LOW_PRIORITY.
  const between = rest.slice(0, Math.max(into, 0));
  if (into < 0 || into > 2 || !between.every(isName)) return undefined;
  const [table, after] = nameAt(rest, into + 1);
  if (table === "") return undefined;
  const tail = rest.slice(after);
  const ignores = find(between, ["ignore"]) >= 0 || has(tail, ["do", "nothing"]) || has(tail, ["where", "not", "exists"]);
  const keeps = ignores || verb === "replace" || find(between, ["replace"]) >= 0;
  if (has(tail, ["on", "conflict"], 0) || has(tail, ["on", "duplicate", "key"], 0)) {
    const changes = tail.slice(find(tail, ["update"]) + 1 || tail.length);
    const change = changeIn(sql, isWord(changes[0], ["set"]) ? changes.slice(1) : changes);
    return { verb: "insert", table, change, keepsOneRow: true, savesAKey: ignores };
  }
  return { verb: "insert", table, keepsOneRow: keeps, savesAKey: ignores };
}

function update(sql: string, rest: Tokens): Statement | undefined {
  let begin = 0;
  while (isWord(rest[begin], ["ignore", "low_priority", "only"])) begin += 1;
  const [table] = nameAt(rest, begin);
  const changes = find(rest, ["set"]);
  if (table === "" || changes < 0) return undefined;
  return { verb: "update", table, change: changeIn(sql, rest.slice(changes + 1)), keepsOneRow: false, savesAKey: false };
}

function select(rest: Tokens): Statement | undefined {
  const source = rest.findIndex((token) => isWord(token, ["from"]));
  const [table] = source < 0 ? [""] : nameAt(rest, source + 1);
  return table === "" ? undefined : { verb: "select", table, keepsOneRow: false, savesAKey: false };
}

/** The first change by an amount in what comes after SET, as it is written. */
function changeIn(sql: string, tokens: Tokens): string | undefined {
  const end = find(tokens, AFTER_SET);
  const condition = end < 0 ? [] : tokens.slice(end);
  const byAmount: string[] = [];
  const fixed = new Set<string>();
  for (const part of split(end < 0 ? tokens : tokens.slice(0, end), ",")) {
    const equals = part.findIndex(({ text }) => text === "=");
    const column = part[equals - 1];
    if (column == null || !isName(column)) continue;
    if (usesItself(column.text, part.slice(equals + 1))) {
      byAmount.push(sql.slice(part[0]?.start, part.at(-1)?.end).trim().split(/\s+/u).join(" "));
    } else {
      fixed.add(column.text);
    }
  }
  // `SET state = 'paid', ... WHERE state = 'open'` finds nothing the second time.
  return condition.some((token) => isName(token) && fixed.has(token.text)) ? undefined : byAmount[0];
}

/** Whether a value is the column with something added to it, or taken from it. */
function usesItself(column: string, value: Tokens): boolean {
  return value.some((token, index) => {
    if (!isName(token) || token.text !== column) return false;
    let first = index;
    let last = index;
    while (first >= 2 && value[first - 1]?.text === ".") first -= 2;
    while (first > 0 && value[first - 1]?.text === "(") {
      const close = closing(value, first - 1);
      const isCall = first > 1 && isName(value[first - 2]);
      if (isCall ? !isWord(value[first - 2], OR_ZERO) : close !== last + 1) break;
      first -= isCall ? 2 : 1;
      last = close;
    }
    return BY_AN_AMOUNT.has(value[first - 1]?.text ?? "") || BY_AN_AMOUNT.has(value[last + 1]?.text ?? "");
  });
}

function closing(tokens: Tokens, opening: number): number {
  const depth = tokens[opening]?.depth;
  const found = tokens.findIndex((token, index) => index > opening && token.text === ")" && token.depth === depth);
  return found < 0 ? tokens.length : found;
}

/** The last part of `shop.payments`, and where the text goes on. */
function nameAt(tokens: Tokens, begin: number): [name: string, after: number] {
  let name = "";
  let index = begin;
  while (isName(tokens[index])) {
    name = tokens[index]?.text ?? "";
    index += 1;
    if (tokens[index]?.text !== ".") break;
    index += 1;
  }
  return [name, index];
}

/** Where the first of these words is, outside of brackets. */
function find(tokens: Tokens, words: readonly string[]): number {
  return tokens.findIndex((token) => token.depth === 0 && isWord(token, words));
}

/** Whether these words come one after the other. */
function has(tokens: Tokens, words: readonly string[], depth?: number): boolean {
  return tokens.some((token, index) => (
    (depth == null || token.depth === depth) && words.every((word, offset) => isWord(tokens[index + offset], [word]))
  ));
}

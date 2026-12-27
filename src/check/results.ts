/** What the rules find, except for what a comment tells to ignore. */
import type { Place } from "./flows.js";
import type { Project } from "./names.js";
import type { Text } from "./repeats.js";

export type Severity = "error" | "recommendation" | "warning";

/** One thing that is wrong or doubtful, with the reason and the way to correct it. */
export interface Diagnostic extends Text {
  readonly code: string;
  readonly severity: Severity;
  readonly file: string;
  readonly line: number;
  readonly workflow: string;
  readonly state: string | null;
}

/** The workflow and the state that a message is about. */
export interface About {
  readonly workflow: string;
  readonly state: string | null;
}

/** The code of each rule. */
export const CODES: ReadonlySet<string> = new Set([
  "FLOW000", "FLOW001", "FLOW002", "FLOW003", "FLOW004", "FLOW005", "FLOW006", "FLOW101", "FLOW102", "FLOW103"
]);
const IGNORES = /^ignore\s+(FLOW\d{3}(?:\s*,\s*FLOW\d{3})*)\b/u;
const EXTERNAL = /^external\b/u;

/** Collects what the rules find. */
export class Results {
  private readonly found = new Map<string, Diagnostic>();
  private readonly ignored = new Set<string>();

  constructor(private readonly project: Project) {}

  /** How many are not told, because a comment says so. */
  get suppressed(): number {
    return this.ignored.size;
  }

  sorted(): Diagnostic[] {
    return [...this.found.values()].sort((one, other) => byText(one.file, other.file) || one.line - other.line || byText(one.code, other.code));
  }

  add(code: string, severity: Severity, { file, line, last }: Omit<Place, "node">, { workflow, state }: About, text: Text): void {
    const key = JSON.stringify([code, file.label, line, state, text.message]);
    const { message, why, fix } = text;
    if (commentsAt({ file, line, last }).some((comment) => ignoredCodes(comment).includes(code))) this.ignored.add(key);
    else if (!this.found.has(key)) {
      this.found.set(key, { code, severity, file: file.label, line, workflow, state, message, why, fix });
    }
  }

  /** Tell about a comment that was meant for this checker and says nothing to it. */
  checkComments(): void {
    for (const file of this.project.files) {
      for (const [line, comment] of file.comments) {
        const codes = ignoredCodes(comment);
        if (EXTERNAL.test(comment) || (codes.length > 0 && codes.every((code) => CODES.has(code)))) continue;
        const word = /^\w*/u.exec(comment)?.[0] ?? "";
        if (Math.max(likeness(word, "ignore"), likeness(word, "external")) < 0.7) continue;
        this.add("FLOW000", "warning", { file, line, last: line }, { workflow: "", state: null }, {
          message: `"// flow: ${comment}" does nothing`,
          why: "a comment has to name the rules it is about, so that it hides no others",
          fix: "write // flow: ignore FLOW001, or // flow: external for a state that other code handles"
        });
      }
    }
  }
}

/** The comments for the checker on the lines of a place. */
function commentsAt({ file, line, last }: Omit<Place, "node">): string[] {
  return [...file.comments].filter(([at]) => line <= at && at <= last).map(([, comment]) => comment);
}

/** Whether a comment says that other code moves Flows on from here. */
export function isMarkedExternal(place: Place): boolean {
  return commentsAt(place).some((comment) => EXTERNAL.test(comment));
}

function ignoredCodes(comment: string): string[] {
  return IGNORES.exec(comment)?.[1]?.split(/\s*,\s*/u) ?? [];
}

export function byText(one: string, other: string): number {
  return one < other ? -1 : Number(one > other);
}

/** 1 for the same text, and 0 for texts that have nothing in common. */
export function likeness(one: string, other: string): number {
  if (one === "" || other === "") return 0;
  let before = new Array<number>(other.length + 1).fill(0);
  for (const letter of one) {
    const row = [0];
    for (let place = 0; place < other.length; place += 1) {
      row.push(letter === other[place] ? (before[place] ?? 0) + 1 : Math.max(row[place] ?? 0, before[place + 1] ?? 0));
    }
    before = row;
  }
  return 2 * (before.at(-1) ?? 0) / (one.length + other.length);
}

/** Writes the result of a run, as text for people and AI or as JSON for programs. */
import type { Severity } from "./results.js";
import type { Report } from "./rules.js";
import type { StateView, WorkflowView } from "./view.js";

/** The result as one JSON object. */
export function asJson(report: Report): string {
  return JSON.stringify({
    workflows: report.views.length,
    errors: countOf(report, "error"),
    suppressed: report.suppressed,
    not_checked: report.unread.length,
    unread: report.unread,
    diagnostics: report.diagnostics,
    graph: report.views
  }, null, 2);
}

/** The result as text: each workflow, what is wrong, and a line of totals. */
export function asText(report: Report): string {
  const lines: string[] = [];
  for (const view of report.views) lines.push(...linesOf(view), "");
  for (const { file, line, severity, code, message, why, fix } of report.diagnostics) {
    lines.push(`${file}:${String(line)}: ${severity} ${code}: ${message}`, `  why: ${why}`, `  fix: ${fix}`, "");
  }
  if (report.unread.length > 0) {
    lines.push("not checked, because it cannot be read before the program runs:");
    for (const { file, line, what } of report.unread) lines.push(`  ${file}:${String(line)}: ${what}`);
    lines.push("");
  }
  if (report.views.length === 0) lines.push(`no workflow found in ${count(report.files, "file")}: nothing was checked`);
  else lines.push(totals(report));
  return lines.join("\n");
}

/** How many of the diagnostics are this bad. */
export function countOf(report: Report, severity: Severity): number {
  return report.diagnostics.filter((found) => found.severity === severity).length;
}

function linesOf({ workflow, file, line, states, complete }: WorkflowView): string[] {
  return [
    `${workflow} (${file}:${String(line)})`, ...states.map((state) => `  ${state.state}${waysOf(state)}${notesOf(state)}`),
    ...(complete ? [] : ["  ... and states, or handlers, that cannot be read"])
  ];
}

function waysOf({ next, ends, reads }: StateView): string {
  const ways = [...new Set(next.map(({ state }) => state)), ...ends, ...(reads ? [] : ["?"])];
  return ways.length === 0 ? "" : ` -> ${ways.join(" | ")}`;
}

function notesOf({ note, reached, reads }: StateView): string {
  const notes = note !== "" ? [`no handler: ${note}`] : reached === false ? ["never reached"] : [];
  if (!reads) notes.push("not all of it can be read");
  return notes.length === 0 ? "" : `  (${notes.join("; ")})`;
}

function totals(report: Report): string {
  return [
    count(report.views.length, "workflow"), count(countOf(report, "error"), "error"),
    count(countOf(report, "warning"), "warning"), count(countOf(report, "recommendation"), "recommendation"),
    `${String(report.suppressed)} suppressed`, `${String(report.unread.length)} not checked`
  ].join(", ");
}

function count(number: number, name: string): string {
  return `${String(number)} ${name}${number === 1 ? "" : "s"}`;
}

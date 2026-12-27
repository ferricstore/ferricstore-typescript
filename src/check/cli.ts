/** The command line of the checker. */
import { parseArgs } from "node:util";
import { BadInputError, Modules, readFiles } from "./files.js";
import { findFlows } from "./flows.js";
import { asJson, asText, countOf } from "./report.js";
import { check } from "./rules.js";
import { Project } from "./names.js";

const USAGE = `usage: ferricstore-check [--json] [--external STATE]... [PATH]...

Finds mistakes in FerricFlow workflow code. It reads the code and never runs it, and it needs
no server. It shows each workflow: compare that with what you want it to do.

A path is a file or a folder, and "." when none is given. Give it the whole project: a handler or
signal in a file that it does not see is missing for it.

  --json             write JSON, for programs
  --external STATE   a state that a signal or another program leaves; can be given more than once

comments in the code:
  // flow: external          the state on this line is left by a signal or another program
  // flow: ignore FLOW003    do not tell this about this line

exit code: 0 no errors (there may be warnings and recommendations), 1 errors,
           2 a path or file that cannot be read
`;

/** Where the command writes. */
export interface Output {
  readonly out: (text: string) => void;
  readonly complain: (text: string) => void;
}

/** Run the command and return its exit code. */
export function main(args: readonly string[], { out, complain }: Output): number {
  try {
    const { values, positionals } = parseArgs({
      args: [...args],
      allowPositionals: true,
      options: {
        external: { type: "string", multiple: true, default: [] },
        help: { type: "boolean", short: "h", default: false },
        json: { type: "boolean", default: false }
      }
    });
    if (values.help) {
      out(USAGE);
      return 0;
    }
    const files = readFiles(positionals.length === 0 ? ["."] : positionals);
    const report = check(findFlows(new Project(files, new Modules(files))), values.external);
    out(`${values.json ? asJson(report) : asText(report)}\n`);
    return countOf(report, "error") > 0 ? 1 : 0;
  } catch (error) {
    if (error instanceof BadInputError) complain(`${error.message}\n`);
    else if (error instanceof RangeError) complain("the code of a workflow is nested too deeply to be read\n");
    else if (error instanceof TypeError && "code" in error && String(error.code).startsWith("ERR_PARSE_ARGS")) {
      complain(`${error.message}\n\n${USAGE}`);
    } else throw error;
    return 2;
  }
}

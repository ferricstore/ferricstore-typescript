import type { CommandExecutor } from "../src/adapters.js";
import type { CommandArgument } from "../src/internal.js";

type Answer = unknown;
type Script = (args: readonly CommandArgument[], turn: number) => Answer;

/** Answers each command by its name. An `Error` is thrown; what is not scripted is answered `OK`. */
export class ScriptedExecutor implements CommandExecutor {
  readonly calls: CommandArgument[][] = [];
  private readonly turns = new Map<string, number>();

  constructor(private readonly script: Readonly<Record<string, readonly Answer[] | Script>>) {}

  async executeCommand(...args: CommandArgument[]): Promise<unknown> {
    return await this.executeCommandArgs(args);
  }

  async executeCommandArgs(args: readonly CommandArgument[]): Promise<unknown> {
    this.calls.push([...args]);
    const name = commandText(args[0]);
    const turn = this.turns.get(name) ?? 0;
    this.turns.set(name, turn + 1);
    const scripted = this.script[name];
    await Promise.resolve();
    const answer = typeof scripted === "function" ? scripted(args, turn) : scripted?.[turn];
    if (answer instanceof Error) throw answer;
    if (answer !== undefined) return answer;
    return name === "FLOW.CLAIM_DUE" ? [] : Buffer.from("OK");
  }

  /** The names of all commands, in the order they came. */
  names(): string[] {
    return this.calls.map((call) => commandText(call[0]));
  }

  /** The calls of one command. */
  of(name: string): CommandArgument[][] {
    return this.calls.filter((call) => call[0] === name);
  }
}

/** An argument as text; bytes are read as UTF-8. */
export function commandText(argument: CommandArgument): string {
  if (Buffer.isBuffer(argument)) return argument.toString("utf8");
  return typeof argument === "string" ? argument : JSON.stringify(argument);
}

/** The text of the argument that follows a word in a command. */
export function textAfter(call: readonly CommandArgument[] | undefined, word: string): string {
  return commandText(argumentAfter(call, word));
}

/** The argument that follows a word in a command. */
export function argumentAfter(call: readonly CommandArgument[] | undefined, word: string): CommandArgument {
  const index = call?.indexOf(word) ?? -1;
  return index < 0 ? undefined : call?.[index + 1];
}

/** A claimed Flow as the server sends it. */
export function claimed(id: string, fields: Readonly<Record<string, unknown>> = {}): Map<string, unknown> {
  return new Map<string, unknown>(Object.entries({
    id,
    type: "email",
    state: "running",
    run_state: "queued",
    partition_key: "tenant-a",
    lease_token: Buffer.from(`lease-of-${id}`),
    fencing_token: 1,
    ...fields
  }));
}

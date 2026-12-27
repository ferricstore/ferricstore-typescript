#!/usr/bin/env node
/** The command `ferricstore-check`. */
import { main } from "./cli.js";

process.exitCode = main(process.argv.slice(2), {
  out: (text) => process.stdout.write(text),
  complain: (text) => process.stderr.write(text)
});

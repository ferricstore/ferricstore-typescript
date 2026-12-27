/** Finds the files of a run, and the file that an import is for. */
import { existsSync, readdirSync, readFileSync, statSync } from "node:fs";
import { basename, dirname, extname, join, resolve } from "node:path";
import { parseFile, type SourceFile } from "./source.js";

const EXTENSIONS = [".ts", ".tsx", ".mts", ".cts", ".js", ".jsx", ".mjs", ".cjs"];
/** Folders with code that somebody else wrote, or that a build made. */
const SKIPPED = new Set(["build", "coverage", "dist", "node_modules", "out", "vendor"]);

/** A path that is missing, or a file that cannot be parsed. The text names all of them. */
export class BadInputError extends Error {}

/** Parse the files and folders. */
export function readFiles(paths: readonly string[]): SourceFile[] {
  const files = new Map<string, SourceFile>();
  const problems: string[] = [];
  for (const root of paths) {
    if (!existsSync(root)) {
      problems.push(`${root}: no such file or folder`);
      continue;
    }
    for (const label of statSync(root).isDirectory() ? filesIn(root) : [root]) {
      const path = resolve(label);
      if (files.has(path)) continue;
      try {
        files.set(path, parseFile(path, label, readFileSync(path, "utf8")));
      } catch (error) {
        problems.push(`${label}: ${reasonOf(error)}`);
      }
    }
  }
  if (problems.length > 0) throw new BadInputError(problems.join("\n"));
  return [...files.values()];
}

function reasonOf(error: unknown): string {
  if (error instanceof RangeError) return "nested too deeply to be read";
  return error instanceof Error ? error.message : String(error);
}

function filesIn(folder: string): string[] {
  const found: string[] = [];
  const entries = readdirSync(folder, { withFileTypes: true });
  for (const entry of entries.sort((one, other) => (one.name < other.name ? -1 : 1))) {
    const path = join(folder, entry.name);
    if (entry.isDirectory()) {
      if (!entry.name.startsWith(".") && !SKIPPED.has(entry.name)) found.push(...filesIn(path));
    } else if (entry.isFile() && EXTENSIONS.includes(extname(entry.name)) && !/\.d\.[cm]?ts$/u.test(entry.name)) {
      found.push(path);
    }
  }
  return found;
}

/** Another name for a folder or file: `@/` for `src/`. */
interface Alias {
  /** What stands before the `*`, or the whole name. */
  readonly before: string;
  readonly after: string;
  readonly isWhole: boolean;
  readonly targets: readonly string[];
}

/** The way from the text in an import to a file. */
export class Modules {
  private readonly byPath: ReadonlyMap<string, SourceFile>;
  private readonly found = new Map<string, SourceFile | undefined>();
  private readonly aliases = new Map<string, readonly Alias[]>();
  private readonly packages: ReadonlyMap<string, string>;

  constructor(files: readonly SourceFile[]) {
    this.byPath = new Map(files.map((file) => [file.path, file]));
    this.packages = packagesOf(files);
  }

  /** The file that an import is for, when it is among those of the run. */
  find(module: string, importer: SourceFile): SourceFile | undefined {
    const folder = dirname(importer.path);
    const key = `${folder}\0${module}`;
    if (!this.found.has(key)) this.found.set(key, this.search(module, folder));
    return this.found.get(key);
  }

  private search(module: string, folder: string): SourceFile | undefined {
    if (module.startsWith(".") || module.startsWith("/")) return this.at(resolve(folder, module));
    for (const alias of this.aliasesOf(folder)) {
      const matches = alias.isWhole ? module === alias.before
        : module.startsWith(alias.before) && module.endsWith(alias.after);
      if (!matches) continue;
      const middle = module.slice(alias.before.length, module.length - alias.after.length);
      for (const target of alias.targets) {
        const file = this.at(alias.isWhole ? target : target.replaceAll("*", () => middle));
        if (file != null) return file;
      }
    }
    return this.inAPackage(module);
  }

  /** A package that is among the files, as in a repository with several of them. */
  private inAPackage(module: string): SourceFile | undefined {
    const parts = module.split("/");
    const length = module.startsWith("@") ? 2 : 1;
    const folder = this.packages.get(parts.slice(0, length).join("/"));
    if (folder == null) return undefined;
    const rest = parts.slice(length).join("/") || "index";
    return this.at(join(folder, "src", rest)) ?? this.at(join(folder, rest));
  }

  private at(path: string): SourceFile | undefined {
    // Code for Node names the file that the compiler will write: "./states.js" is "./states.ts".
    const plain = path.replace(/\.([cm]?)jsx?$/u, "");
    const candidates = [
      path,
      ...[plain, path].flatMap((name) => EXTENSIONS.map((extension) => `${name}${extension}`)),
      ...EXTENSIONS.map((extension) => join(path, `index${extension}`))
    ];
    for (const candidate of candidates) {
      const file = this.byPath.get(candidate);
      if (file != null) return file;
    }
    return undefined;
  }

  /** The names for folders that the nearest `tsconfig.json` and `package.json` give. */
  private aliasesOf(folder: string): readonly Alias[] {
    const known = this.aliases.get(folder);
    if (known != null) return known;
    const own = [
      ...pathsOf(join(folder, "tsconfig.json")), ...pathsOf(join(folder, "jsconfig.json")), ...importsOf(folder)
    ];
    const parent = dirname(folder);
    const isEnd = parent === folder || basename(folder) === "node_modules";
    const aliases = own.length > 0 || isEnd ? own : this.aliasesOf(parent);
    this.aliases.set(folder, aliases);
    return aliases;
  }
}

function packagesOf(files: readonly SourceFile[]): Map<string, string> {
  const packages = new Map<string, string>();
  const seen = new Set<string>();
  for (const file of files) {
    for (let folder = dirname(file.path); !seen.has(folder); folder = dirname(folder)) {
      seen.add(folder);
      const name = (readJson(join(folder, "package.json")) as { name?: unknown } | undefined)?.name;
      if (typeof name === "string" && !packages.has(name)) packages.set(name, folder);
    }
  }
  return packages;
}

function pathsOf(file: string, steps = 0): Alias[] {
  const config = readJson(file) as {
    compilerOptions?: { baseUrl?: string; paths?: Record<string, string[]> };
    extends?: string | string[];
  } | undefined;
  if (config == null) return [];
  const { baseUrl, paths } = config.compilerOptions ?? {};
  const base = resolve(dirname(file), baseUrl ?? ".");
  const found = Object.entries(paths ?? {}).map(([name, targets]) => aliasOf(name, targets, base));
  if (baseUrl != null) found.push(aliasOf("*", ["*"], base));
  if (found.length > 0 || steps > 5) return found;
  return [config.extends ?? []].flat().filter((other) => other.startsWith(".")).flatMap((other) => {
    const path = resolve(dirname(file), other);
    return pathsOf(extname(path) === ".json" ? path : `${path}.json`, steps + 1);
  });
}

function importsOf(folder: string): Alias[] {
  const imports = (readJson(join(folder, "package.json")) as { imports?: Record<string, unknown> } | undefined)?.imports;
  return Object.entries(imports ?? {}).map(([name, target]) => aliasOf(name, textsIn(target), folder));
}

function textsIn(value: unknown): string[] {
  if (typeof value === "string") return [value];
  return typeof value === "object" && value != null ? Object.values(value).flatMap(textsIn) : [];
}

function aliasOf(name: string, targets: readonly string[], base: string): Alias {
  const star = name.indexOf("*");
  return {
    before: star < 0 ? name : name.slice(0, star),
    after: star < 0 ? "" : name.slice(star + 1),
    isWhole: star < 0,
    targets: targets.map((target) => resolve(base, target))
  };
}

/** A JSON file that may have comments, as `tsconfig.json` does. */
function readJson(file: string): unknown {
  if (!existsSync(file)) return undefined;
  const text = readFileSync(file, "utf8");
  try {
    return JSON.parse(text);
  } catch {
    const plain = text.replace(/("(?:[^"\\]|\\.)*")|\/\/[^\n]*|\/\*[\s\S]*?\*\//gu, (_all, quoted?: string) => quoted ?? "");
    try {
      return JSON.parse(plain.replace(/,(\s*[}\]])/gu, "$1"));
    } catch {
      return undefined;
    }
  }
}

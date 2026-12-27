import { readFileSync, readdirSync } from "node:fs";
import { join, relative } from "node:path";
import ts from "typescript";

/** One TypeScript example from a doc comment or from a Markdown page. */
export interface DocumentationExample {
  readonly code: string;
  /** Path of the file that holds the example, relative to the repository. */
  readonly file: string;
  /** Line of the first line of code, counted from 1. */
  readonly line: number;
  /** What a whole program prints, from the "text" block below it. */
  readonly output?: string;
  /** A Markdown fence that starts with "ts run" is a whole program. */
  readonly runnable: boolean;
}

const packageEntries: Readonly<Record<string, string>> = {
  "@ferricstore/ferricstore": "src/index.ts",
  "@ferricstore/ferricstore/langgraph": "src/langgraph.ts",
  "@ferricstore/ferricstore/openai-agents": "src/openai-agents.ts"
};
const contextModule = "tests/documentation/example-context.ts";
const generatedDocs = new Set(["api", "agent-api"]);

/** Every example of the doc comments under src/, of README.md and of the pages under docs/. */
export function collectExamples(root: string): DocumentationExample[] {
  const sources = listFiles(join(root, "src"), ".ts").flatMap((path) => commentExamples(root, path));
  const pages = documentationPages(root)
    .flatMap((path) => fencedExamples(root, path, readFileSync(path, "utf8"), 1));
  return [...sources, ...pages];
}

/** README.md and the hand-written pages under docs/. */
export function documentationPages(root: string): string[] {
  return [join(root, "README.md"), ...listFiles(join(root, "docs"), ".md")];
}

/** Type-check the examples against the package; one line of text for every problem. */
export function checkExamples(root: string, examples: readonly DocumentationExample[]): string[] {
  const options = compilerOptions(root);
  const scope = importableNames(root);
  const virtual = new Map(examples.map((example, index) => [
    join(root, "tests/documentation/examples", `example-${index}.ts`),
    // A whole program must import all that it uses.
    { example, text: moduleText(example.code, example.runnable ? new Map() : scope) }
  ]));
  const host = ts.createCompilerHost(options, true);
  const readFile = host.readFile.bind(host);
  const fileExists = host.fileExists.bind(host);
  const getSourceFile = host.getSourceFile.bind(host);
  host.fileExists = (path) => virtual.has(path) || fileExists(path);
  host.readFile = (path) => virtual.get(path)?.text ?? readFile(path);
  host.getSourceFile = (path, languageVersion, onError, shouldCreate) => {
    const text = virtual.get(path)?.text;
    return text == null
      ? getSourceFile(path, languageVersion, onError, shouldCreate)
      : ts.createSourceFile(path, text, languageVersion, true);
  };
  const program = ts.createProgram([...virtual.keys()], options, host);
  return [...virtual].flatMap(([path, { example }]) => {
    const source = program.getSourceFile(path);
    if (source == null) return [`${example.file}:${example.line}: the example was not compiled`];
    return [...program.getSyntacticDiagnostics(source), ...program.getSemanticDiagnostics(source)]
      .map((diagnostic) => {
        const line = source.getLineAndCharacterOfPosition(diagnostic.start ?? 0).line;
        const message = ts.flattenDiagnosticMessageText(diagnostic.messageText, " ");
        return `${example.file}:${example.line + line - 1}: ${message}`;
      });
  });
}

/** Public functions, classes, interfaces and methods whose comment has no example. */
export function withoutExample(root: string): string[] {
  const { checker, modules } = publicModules(root);
  const isOurs = (symbol: ts.Symbol): boolean => symbol.declarations?.some((declaration) =>
    !declaration.getSourceFile().fileName.includes("node_modules")) ?? false;
  const isHidden = (symbol: ts.Symbol): boolean => symbol.declarations?.every((declaration) =>
    (ts.getCombinedModifierFlags(declaration) & (ts.ModifierFlags.Private | ts.ModifierFlags.Protected)) !== 0) ?? false;
  const hasTag = (symbol: ts.Symbol, name: string): boolean =>
    symbol.getJsDocTags(checker).some((tag) => tag.name === name);
  const missing = new Set<string>();
  for (const { exports, name } of modules) {
    if (!name.startsWith("@ferricstore/")) continue;
    for (const exported of exports) {
      const symbol = (exported.flags & ts.SymbolFlags.Alias) === 0 ? exported : checker.getAliasedSymbol(exported);
      if (!isOurs(symbol)) continue;
      if ((symbol.flags & (ts.SymbolFlags.Function | ts.SymbolFlags.Class | ts.SymbolFlags.Interface)) !== 0 &&
        !hasTag(symbol, "example")) missing.add(symbol.name);
      if ((symbol.flags & (ts.SymbolFlags.Class | ts.SymbolFlags.Interface)) === 0) continue;
      const members = [
        ...checker.getPropertiesOfType(checker.getDeclaredTypeOfSymbol(symbol)),
        ...(symbol.exports == null ? [] : symbol.exports.values())
      ];
      for (const member of members) {
        if ((member.flags & ts.SymbolFlags.Method) === 0 || !isOurs(member) || isHidden(member)) continue;
        if (!hasTag(member, "example") && !hasTag(member, "internal")) missing.add(`${symbol.name}.${member.name}`);
      }
    }
  }
  return [...missing].sort();
}

/** Puts the imports that an example leaves out before its first line. */
export function importer(root: string): (example: DocumentationExample) => string {
  const scope = importableNames(root);
  return ({ code, runnable }) => runnable ? code : `${importLine(code, scope)} ${code}`;
}

/** The example as a module: one line of imports, then its code. */
function moduleText(code: string, scope: ReadonlyMap<string, string>): string {
  return `${importLine(code, scope)}\n${code}\nexport {};\n`;
}

/** The imports of the names that the code leaves undeclared. */
function importLine(code: string, scope: ReadonlyMap<string, string>): string {
  const source = ts.createSourceFile("example.ts", code, ts.ScriptTarget.Latest, true);
  const declared = new Set<string>();
  const used = new Set<string>();
  const visit = (node: ts.Node): void => {
    if (ts.isIdentifier(node)) {
      if (isDeclaration(node)) declared.add(node.text);
      else if (!isMemberName(node)) used.add(node.text);
    }
    ts.forEachChild(node, visit);
  };
  visit(source);
  const imports = new Map<string, string[]>();
  for (const name of used) {
    const module = scope.get(name);
    if (module != null && !declared.has(name)) imports.set(module, [...imports.get(module) ?? [], name]);
  }
  return [...imports].map(([module, names]) => `import { ${names.join(", ")} } from "${module}";`).join(" ");
}

/** Names an example may use without importing them, with the module that has them. */
function importableNames(root: string): Map<string, string> {
  const names = new Map<string, string>();
  for (const { exports, name } of publicModules(root).modules) {
    for (const exported of exports) if (!names.has(exported.name)) names.set(exported.name, name);
  }
  return names;
}

/** The entry points of the package, after the names that examples take for granted. */
function publicModules(root: string): {
  checker: ts.TypeChecker;
  modules: { readonly exports: readonly ts.Symbol[]; readonly name: string }[];
} {
  const entries = [
    [join(root, contextModule), "../example-context.js"] as const,
    ...Object.entries(packageEntries).map(([name, path]) => [join(root, path), name] as const)
  ];
  const program = ts.createProgram(entries.map(([path]) => path), compilerOptions(root));
  const checker = program.getTypeChecker();
  const modules = entries.map(([path, name]) => {
    const source = program.getSourceFile(path);
    const symbol = source == null ? undefined : checker.getSymbolAtLocation(source);
    if (symbol == null) throw new Error(`${path} is not a module`);
    return { exports: checker.getExportsOfModule(symbol), name };
  });
  return { checker, modules };
}

function compilerOptions(root: string): ts.CompilerOptions {
  const configPath = join(root, "tsconfig.json");
  const config = ts.parseJsonConfigFileContent(
    ts.readConfigFile(configPath, (path) => ts.sys.readFile(path)).config,
    ts.sys,
    root,
    undefined,
    configPath
  );
  return {
    ...config.options,
    declaration: false,
    declarationMap: false,
    isolatedModules: false,
    noEmit: true,
    verbatimModuleSyntax: false
  };
}

function isDeclaration(node: ts.Identifier): boolean {
  const parent = node.parent;
  return (ts.isVariableDeclaration(parent) || ts.isParameter(parent) || ts.isFunctionDeclaration(parent) ||
    ts.isClassDeclaration(parent) || ts.isInterfaceDeclaration(parent) || ts.isTypeAliasDeclaration(parent) ||
    ts.isBindingElement(parent) || ts.isImportSpecifier(parent) || ts.isImportClause(parent) ||
    ts.isNamespaceImport(parent) || ts.isTypeParameterDeclaration(parent)) && parent.name === node;
}

function isMemberName(node: ts.Identifier): boolean {
  const parent = node.parent;
  return ts.isPropertyAccessExpression(parent) && parent.name === node ||
    ts.isPropertyAssignment(parent) && parent.name === node ||
    ts.isMethodDeclaration(parent) && parent.name === node ||
    ts.isPropertySignature(parent) && parent.name === node ||
    ts.isBindingElement(parent) && parent.propertyName === node;
}

function commentExamples(root: string, path: string): DocumentationExample[] {
  const text = readFileSync(path, "utf8");
  return [...text.matchAll(/\/\*\*[\s\S]*?\*\//gu)].flatMap((match) => {
    const comment = match[0].split("\n").map((line) => line.replace(/^\s*\* ?/u, "")).join("\n");
    return fencedExamples(root, path, comment, text.slice(0, match.index).split("\n").length);
  });
}

function fencedExamples(root: string, path: string, text: string, firstLine: number): DocumentationExample[] {
  const examples: DocumentationExample[] = [];
  const lines = text.split("\n");
  for (let index = 0; index < lines.length; index += 1) {
    const fence = /^(\s*)```(?:ts|typescript)( run)?\s*$/u.exec(lines[index] ?? "");
    if (fence == null) continue;
    const start = index + 1;
    const end = lines.findIndex((line, at) => at >= start && line.trim() === "```");
    if (end < 0) throw new Error(`${relative(root, path)}:${firstLine + index}: the example has no end`);
    const indent = fence[1] ?? "";
    const output = fence[2] == null ? undefined : printedText(lines, end + 1);
    examples.push({
      code: lines.slice(start, end).map((line) => line.startsWith(indent) ? line.slice(indent.length) : line).join("\n"),
      file: relative(root, path),
      line: firstLine + start,
      ...(output == null ? {} : { output }),
      runnable: fence[2] != null
    });
    index = end;
  }
  return examples;
}

/** The "text" block that follows a program after a line that ends in "prints:". */
function printedText(lines: readonly string[], from: number): string | undefined {
  const start = lines.findIndex((line, at) => at >= from && line.startsWith("```"));
  if (lines[start] !== "```text" || !lines.slice(from, start).some((line) => line.endsWith("prints:"))) return undefined;
  const end = lines.findIndex((line, at) => at > start && line === "```");
  return lines.slice(start + 1, end).join("\n");
}

function listFiles(directory: string, extension: string): string[] {
  return readdirSync(directory, { withFileTypes: true }).flatMap((entry) => {
    const path = join(directory, entry.name);
    if (entry.isDirectory()) return generatedDocs.has(entry.name) ? [] : listFiles(path, extension);
    return entry.isFile() && entry.name.endsWith(extension) ? [path] : [];
  }).sort();
}

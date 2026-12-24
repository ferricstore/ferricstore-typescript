import { existsSync, readFileSync } from "node:fs";
import { dirname, join, relative, resolve } from "node:path";

import { documentationPages } from "./examples.js";

const repositoryUrl = /^https:\/\/github\.com\/ferricstore\/ferricstore-typescript\/(?:blob|tree)\/main\/(.*)$/u;
const packageUrl = /^https:\/\/unpkg\.com\/@ferricstore\/ferricstore\/(.*)$/u;

/** Links of README.md and the guides that lead to no file, or to no heading. */
export function brokenLinks(root: string): string[] {
  return documentationPages(root).flatMap((page) => {
    const file = relative(root, page);
    const text = withoutCode(readFileSync(page, "utf8"));
    return [...text.matchAll(/\]\(([^)\s]+)\)/gu)].flatMap(([, link = ""]) => {
      const problem = linkProblem(root, page, link);
      return problem == null ? [] : [`${file}: ${link}: ${problem}`];
    });
  });
}

function linkProblem(root: string, page: string, link: string): string | undefined {
  const inRepository = repositoryUrl.exec(link)?.[1] ?? packageUrl.exec(link)?.[1];
  if (inRepository == null && /^[a-z]+:/u.test(link)) return undefined;
  // npm shows the README too, where a relative link leads nowhere.
  if (inRepository == null && page === join(root, "README.md")) return "a link in the README needs the whole address";
  const [path = "", anchor] = (inRepository ?? link).split("#");
  const target = path === "" ? page : resolve(inRepository == null ? dirname(page) : root, path);
  if (!existsSync(target)) return "no such file";
  if (anchor == null || headings(readFileSync(target, "utf8")).has(anchor)) return undefined;
  return "no such heading";
}

/** The anchors that GitHub gives to the headings of a page. */
function headings(text: string): Set<string> {
  return new Set([...withoutCode(text).matchAll(/^#+ (.+)$/gmu)].map(([, title = ""]) =>
    title.toLowerCase().replace(/[^\p{L}\p{N}\s_-]/gu, "").trim().replace(/\s/gu, "-")));
}

function withoutCode(text: string): string {
  return text.replace(/^(\s*)```[\s\S]*?^\1```\s*$/gmu, "");
}

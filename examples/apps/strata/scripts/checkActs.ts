// What is wrong with content/acts.yaml, as plain sentences: a step with no seconds, an act that writes minutes its steps do not
// add up to, a bad drawer target, an explainer that is not there, a drawer entry with no snippet. The vite build calls it (a bad
// script never ships); `pnpm check:acts` runs it alone.
//
// It never looks at repo paths: the Apps build runs on compute that has the app folder and nothing above it. The drawer's code is
// extracted from the repo before the upload (`node scripts/extract_sources.mjs`, which `pnpm build` runs and `gbx:app:deploy` runs
// through `pnpm build`) into client/src/generated/sources.json, which is uploaded with the app. Here every drawer entry is checked
// against that file.
import { existsSync, readFileSync } from "node:fs";
import path from "node:path";
import { parse } from "yaml";
import { validateActs, validateExplainers } from "../client/src/shell/content";
import { sourceKey, type SourceEntry } from "../client/src/shell/sources";
import type { ActsFile } from "../client/src/shell/types";

export const SOURCES_FILE = "client/src/generated/sources.json";

export const MISSING_SOURCES = `${SOURCES_FILE} is missing. The code the under-the-hood drawer shows is copied out of the repo before the app is uploaded: run "pnpm extract" (node scripts/extract_sources.mjs) in the repo checkout, then deploy again (gbx:app:deploy runs it as part of pnpm build).`;

export function actsProblems(appDir: string): string[] {
  const file = path.join(appDir, SOURCES_FILE);
  if (!existsSync(file)) return [MISSING_SOURCES];
  let sources: Record<string, SourceEntry>;
  try {
    sources = JSON.parse(readFileSync(file, "utf8")) as Record<string, SourceEntry>;
  } catch {
    return [`${SOURCES_FILE} is not valid JSON. Run "pnpm extract" in the repo checkout to write it again.`];
  }
  const acts = parse(readFileSync(path.join(appDir, "content", "acts.yaml"), "utf8")) as ActsFile;
  const explainers = parse(readFileSync(path.join(appDir, "content", "explainers.yaml"), "utf8"));
  // The file of a drawer entry is the repo's, which is not here: the snippet in sources.json stands for it.
  const problems = [...validateActs(acts, { explainers, fileExists: () => true }), ...validateExplainers(explainers)];
  for (const act of acts.acts ?? []) {
    for (const step of act.steps ?? []) {
      for (const d of step.drawer ?? []) {
        if (!d.file || !d.start) continue;
        const have = sources[sourceKey(d)];
        if (!have || have.missing) problems.push(`step ${step.id}: no code was extracted for the drawer entry ${d.file} (${d.start}). Run "pnpm extract" in the repo checkout, then deploy again`);
      }
    }
  }
  return problems;
}

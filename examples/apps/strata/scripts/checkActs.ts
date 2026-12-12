// What is wrong with content/acts.yaml, as plain sentences: a step with no seconds, an act that writes minutes its steps do not
// add up to, an explainer or drawer file that is not there. The vite build calls it (a bad script never ships); `pnpm check:acts`
// runs it alone.
import { existsSync, readFileSync } from "node:fs";
import path from "node:path";
import { parse } from "yaml";
import { validateActs } from "../client/src/shell/content";

export function actsProblems(appDir: string): string[] {
  const repo = path.resolve(appDir, "../../..");
  const acts = parse(readFileSync(path.join(appDir, "content", "acts.yaml"), "utf8"));
  const explainers = parse(readFileSync(path.join(appDir, "content", "explainers.yaml"), "utf8"));
  return validateActs(acts, { explainers, fileExists: (f) => existsSync(path.join(repo, f)) });
}

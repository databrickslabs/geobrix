// pnpm check:acts: fails when content/acts.yaml is wrong (see checkActs.ts). The build runs the same check.
import path from "node:path";
import { fileURLToPath } from "node:url";
import { actsProblems } from "./checkActs";

const problems = actsProblems(path.resolve(path.dirname(fileURLToPath(import.meta.url)), ".."));
if (problems.length > 0) {
  console.error(`content/acts.yaml has ${problems.length} problem${problems.length === 1 ? "" : "s"}:\n- ${problems.join("\n- ")}`);
  process.exit(1);
}
console.log("check_acts: content/acts.yaml is valid");

// Sets a rehearsal's time on screen against the plan.
//
//   pnpm timing <recording>            a recording's name, or the path of its folder
//
// A rehearsal (the dev target, STRATA_REHEARSAL=1) keeps one dwell entry per step: when it came into view and when it left.
// This prints, step by step, the seconds in content/acts.yaml against the seconds the rehearsal spent, and the critical-path
// total (every step that is not skim). A recording is looked for in STRATA_RECORDINGS_DIR, then in e2e/fixtures/recording.
import { existsSync, readdirSync, readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { parse } from "yaml";
import { dwellFromFiles, formatReport, timingReport, type TimedAct } from "../server/timing";

const app = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");

function findRecording(arg: string): string | null {
  const candidates = [path.resolve(arg), ...(process.env.STRATA_RECORDINGS_DIR ? [path.join(process.env.STRATA_RECORDINGS_DIR, arg)] : []), path.join(app, "e2e", "fixtures", "recording", arg)];
  return candidates.find((c) => existsSync(c) && readdirSync(c).some((f) => f.endsWith(".json"))) ?? null;
}

const arg = process.argv[2];
if (!arg) {
  console.error("usage: pnpm timing <recording>   (a recording's name, or the path of its folder)");
  process.exit(2);
}
const dir = findRecording(arg);
if (!dir) {
  console.error(`no recording ${arg}: looked for the path, STRATA_RECORDINGS_DIR/${arg} and e2e/fixtures/recording/${arg}`);
  process.exit(2);
}
const acts = (parse(readFileSync(path.join(app, "content", "acts.yaml"), "utf8")) as { acts: TimedAct[] }).acts;
const files = readdirSync(dir).filter((f) => f.endsWith(".d.json"));
const dwell = dwellFromFiles(files.map((f) => readFileSync(path.join(dir, f), "utf8")));
if (dwell.length === 0) {
  console.error(`the recording ${path.basename(dir)} has no step dwell: it was made before steps were timed, or nothing was on screen while it recorded (live mode).`);
  process.exit(1);
}
console.log(formatReport(timingReport(acts, dwell), path.basename(dir)));

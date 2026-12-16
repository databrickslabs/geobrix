// Adds the Agent's answers to the recording the end-to-end tests play (e2e/fixtures/recording/e2e/): one captured stream for each question of the chips that
// has a canned answer in the fake Genie (server/dev/fakes.ts), the shapes the Strata space returned when the questions were validated. The streams are
// written as a rehearsal keeps them (the pieces and the time of each), so the app replays them with no request but the question's own. Safe to run again: it
// replaces the Genie files it made before.
//
//   pnpm exec tsx scripts/record_e2e_genie.ts      (`pnpm e2e:fixture` runs it after it records the walk)
import { readdir, readFile, rm } from "node:fs/promises";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { parse } from "yaml";
import { makeRecorder } from "../server/recorder.js";
import { localRoot } from "../server/recordingFs.js";
import { genieEvents, questionAnswer } from "../server/dev/fakes.js";

const app = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const root = path.join(app, "e2e/fixtures/recording");
const NAME = "e2e";
const ROUTE = "/api/genie/default/messages";
const FIXTURES = path.join(app, "fixtures");
/** The most rows of a long answer the recording keeps; the manifest still says how many Genie produced, as it does for a long one. */
const KEEP_ROWS = 60;
/** The pieces of a stream, the milliseconds after the request each is written: short, so a test does not wait. */
const AT = [0, 30, 60, 90, 120, 150, 180];

const questions = (parse(await readFile(path.join(app, "content/explainers.yaml"), "utf8")) as { "agent-genie": { questions: { id: string; text: string; follows?: string }[] } })["agent-genie"].questions;

// The files made before, by their route: a recording made again has the Genie ones once.
const dir = path.join(root, NAME);
for (const f of await readdir(dir)) {
  const rec = JSON.parse(await readFile(path.join(dir, f), "utf8")) as { route: string };
  if (rec.route === ROUTE) await rm(path.join(dir, f));
}

const recorder = makeRecorder(localRoot(root).open(NAME), { maxBytes: 8 * 1024 * 1024 });
const kept: string[] = [];
for (const q of questions) {
  const a = questionAnswer(q.text, FIXTURES);
  if (!a) continue;
  const total = a.rows.length > KEEP_ROWS ? a.rows.length : undefined;
  const events = genieEvents({ ...a, rows: a.rows.slice(0, KEEP_ROWS) }, { conversationId: "c1", total });
  const pieces = events.map((e) => Buffer.from(`data: ${JSON.stringify(e)}\n\n`));
  const chunks = pieces.map((p, i) => ({ at: AT[Math.min(i, AT.length - 1)], length: p.length }));
  // A question asked as a follow-up carries the conversation it continues.
  const params: Record<string, unknown> = q.follows ? { content: q.text, conversationId: "c1" } : { content: q.text };
  await recorder.capture({ route: ROUTE, params, status: 200, headers: { "content-type": "text/event-stream", "cache-control": "no-cache" }, body: Buffer.concat(pieces).toString("base64"), ms: chunks.at(-1)!.at, chunks });
  kept.push(q.id);
}
const stats = await recorder.stats();
console.log(`genie answers kept for ${kept.join(", ")}; the recording holds ${stats.count} files, ${(stats.bytes / 1024).toFixed(0)} KB`);

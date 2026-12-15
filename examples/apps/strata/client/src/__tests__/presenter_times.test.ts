// The Times table of the presenter runbook is the act script's own arithmetic: it cannot drift from `seconds` and `skim`.
import { readFileSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { expect, test } from "vitest";
import { parse } from "yaml";
import { actSeconds, formatDuration, totalSeconds, type TimedAct } from "../../../server/timing";

const APP = resolve(dirname(fileURLToPath(import.meta.url)), "../../..");
const PRESENTER = resolve(APP, "../../notebooks/strata/PRESENTER.md");
const script = parse(readFileSync(resolve(APP, "content/acts.yaml"), "utf8")) as { acts: TimedAct[] };

/** The rows of the Times table: the topic's name, then its critical path and its full run as written. */
function timesTable(): Map<string, [string, string]> {
  const lines = readFileSync(PRESENTER, "utf8").split("\n");
  const head = lines.findIndex((l) => /^\|\s*Topic\s*\|\s*Critical path\s*\|\s*Full run\s*\|/.test(l));
  expect(head, "the Times table has a Topic | Critical path | Full run header").toBeGreaterThanOrEqual(0);
  const rows = new Map<string, [string, string]>();
  for (const l of lines.slice(head + 2)) {
    if (!l.startsWith("|")) break;
    const cells = l.split("|").slice(1, -1).map((c) => c.trim().replace(/\*\*/g, ""));
    rows.set(cells[0], [cells[1], cells[2]]);
  }
  return rows;
}

test("each topic's row is its critical path and its full run, as m:ss", () => {
  const rows = timesTable();
  for (const a of script.acts) {
    const s = actSeconds(a);
    expect(rows.get(a.title as string), a.id).toEqual([formatDuration(s.critical), formatDuration(s.full)]);
  }
});

test("the Total row is the talk's totals, and there is no row for a topic that is not in the talk", () => {
  const rows = timesTable();
  const t = totalSeconds(script.acts);
  expect(rows.get("Total")).toEqual([formatDuration(t.critical), formatDuration(t.full)]);
  expect([...rows.keys()]).toEqual([...script.acts.map((a) => a.title), "Total"]);
});

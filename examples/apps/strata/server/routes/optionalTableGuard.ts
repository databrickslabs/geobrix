// A query that reads a table this workspace may not have made yet (the methane plumes are made only where the EMIT run was) is answered cleanly, never
// with a 500: when its table does not exist, the answer is a 200 with no rows and the reason in `x-strata-unavailable`, and the client treats it as
// "building". Which queries, and which tables, is read from the SQL: a line `-- optional-table: <table>` (one for each table) at the top of the file.
//
// Only a table that is not there is answered this way. Any other failure of the check (no grant, the warehouse down) lets the request through to AppKit's
// analytics route, so a real fault stays loud. A table that is there is remembered for ten minutes, one that is not for fifteen seconds, so a run that
// makes it shows up on the next ask. The guard sits behind the rehearsal's recording (the answer is recorded like any other) and in front of AppKit's route.
import { readdirSync, readFileSync } from "node:fs";
import path from "node:path";
import type express from "express";
import type { SqlRunner } from "../sql/runner.js";
import { appCaches } from "../cache/registry.js";
import { normalisePath } from "./rehearse.js";

const QUERY_PATH = /^\/api\/analytics\/query\/([^/]+)$/;
const MARKER = /^--\s*optional-table:\s*(\w+)\s*$/gm;
const NOT_THERE = /TABLE_OR_VIEW_NOT_FOUND|cannot be found|does not exist/i;

/** The tables each query (key, lower case) needs, for the queries of `dir` that name any. */
export function optionalTables(dir: string): Map<string, string[]> {
  const out = new Map<string, string[]>();
  for (const f of readdirSync(dir)) {
    if (!f.endsWith(".sql")) continue;
    const tables = [...readFileSync(path.join(dir, f), "utf8").matchAll(MARKER)].map((m) => m[1]);
    if (tables.length) out.set(f.slice(0, -4).toLowerCase(), tables);
  }
  return out;
}

export interface OptionalTableOptions {
  dir: string;
  /** `catalog.schema` (or the schema alone) the tables are in. */
  schemaFqn: string;
  /** Asks the warehouse; none (no workspace) means the guard steps aside. */
  runner: SqlRunner | undefined;
  now?: () => number;
  okMs?: number;
  missingMs?: number;
}

const quote = (fqn: string) => fqn.split(".").map((p) => `\`${p.replace(/`/g, "")}\``).join(".");

export function optionalTableGuard(o: OptionalTableOptions): express.RequestHandler {
  const needs = optionalTables(o.dir);
  const now = o.now ?? Date.now;
  const known = new Map<string, { there: boolean | null; until: number; asking?: Promise<boolean | null> }>();
  appCaches.register("optional-table.known", "which optional tables exist (a table that is there is kept 10 minutes, one that is not 15 seconds)", () => {
    const n = [...known.values()].filter((k) => k.there !== null).length;
    known.clear();
    return n;
  });

  /** true: there; false: not there; null: could not tell (the route decides). */
  const isThere = (table: string): Promise<boolean | null> => {
    const k = known.get(table);
    if (k?.asking) return k.asking;
    if (k && k.until > now()) return Promise.resolve(k.there);
    const asking = (async () => {
      try {
        await o.runner!.run(`SELECT 1 FROM ${quote(o.schemaFqn)}.${quote(table)} LIMIT 1`, []);
        known.set(table, { there: true, until: now() + (o.okMs ?? 600_000) });
        return true;
      } catch (e) {
        if (NOT_THERE.test(e instanceof Error ? e.message : String(e))) {
          known.set(table, { there: false, until: now() + (o.missingMs ?? 15_000) });
          return false;
        }
        known.delete(table);
        return null;
      }
    })();
    known.set(table, { there: null, until: 0, asking });
    return asking;
  };

  return (req, res, next) => {
    if (req.method !== "POST" || !o.runner || needs.size === 0) return next();
    const key = QUERY_PATH.exec(normalisePath(req.path))?.[1]?.toLowerCase();
    const tables = key ? needs.get(key) : undefined;
    if (!tables) return next();
    void Promise.all(tables.map(isThere)).then((there) => {
      const i = there.indexOf(false);
      if (i < 0) return next();
      const reason = `the table ${tables[i]} is not made in this workspace yet`;
      res.status(200).set("x-strata-unavailable", reason).json({ unavailable: reason, rows: [] });
    });
  };
}

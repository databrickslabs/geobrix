// An analytics query that takes an AOI (`:aoi_wkt` in its SQL) is served by AppKit's analytics route, which binds the WKT but
// checks nothing about it. This guard sits in front of that route and gives every such query the same bounds as any other path
// that takes an AOI: a preset lease as it is, anything else the checks of a drawn area (see validateSavedAoi), so an oversized or
// malformed outline never reaches the warehouse.
//
// It is generic: the queries that take `:aoi_wkt` are found in the queries folder, so a query added later is covered without a
// change here. The path is read the way Express matches the route (decoded, case-insensitive, no trailing slash), by the same
// `normalisePath` the recording uses, so a different spelling of the path does not get around it.
import { readdirSync, readFileSync } from "node:fs";
import path from "node:path";
import type express from "express";
import { validateSavedAoi } from "../aoi.js";
import { HttpError, sendError } from "../http.js";
import { normalisePath } from "./rehearse.js";

const QUERY_PATH = /^\/api\/analytics\/query\/([^/]+)$/;
const TAKES_AOI = /:aoi_wkt\b/;

/** The keys (lower case) of the queries in `dir` whose SQL takes `:aoi_wkt`. */
export function aoiQueryKeys(dir: string): Set<string> {
  const keys = new Set<string>();
  for (const f of readdirSync(dir)) {
    if (f.endsWith(".sql") && TAKES_AOI.test(readFileSync(path.join(dir, f), "utf8"))) keys.add(f.slice(0, -4).toLowerCase());
  }
  return keys;
}

/** The text of a parameter as the analytics client sends it (`{__sql_type, value}`) or as plain text. */
function textOf(p: unknown): unknown {
  return p !== null && typeof p === "object" ? (p as { value?: unknown }).value : p;
}

export function aoiQueryGuard(dir = process.env.STRATA_QUERIES_DIR || path.join(process.cwd(), "config", "queries")): express.RequestHandler {
  const keys = aoiQueryKeys(dir);
  return (req, res, next) => {
    if (req.method !== "POST") return next();
    // A key that is not one of the AOI queries (or is not a query at all) is for AppKit to answer, 404 included.
    const key = QUERY_PATH.exec(normalisePath(req.path))?.[1];
    if (!key || !keys.has(key)) return next();
    const parameters = (req.body as { parameters?: Record<string, unknown> } | undefined)?.parameters;
    const check = validateSavedAoi(textOf(parameters?.aoi_wkt));
    if (!check.ok) return sendError(res, new HttpError(check.error, 400));
    next();
  };
}

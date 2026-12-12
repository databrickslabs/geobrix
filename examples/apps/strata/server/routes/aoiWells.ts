// The wells query of an AOI (`aoi_wells`) is served by AppKit's analytics route, which binds the WKT but checks nothing about
// it. This guard sits in front of that route and gives the query the same bounds as any other path that takes an AOI: a
// preset lease as it is, anything else the checks of a drawn area (see validateSavedAoi), so an oversized or malformed
// outline never reaches the warehouse.
import type express from "express";
import { validateSavedAoi } from "../aoi.js";
import { sendError, HttpError } from "../http.js";

export const AOI_WELLS_PATH = "/api/analytics/query/aoi_wells";

/** The text of a parameter as the analytics client sends it (`{__sql_type, value}`) or as plain text. */
function textOf(p: unknown): unknown {
  return p !== null && typeof p === "object" ? (p as { value?: unknown }).value : p;
}

export function aoiWellsGuard(): express.RequestHandler {
  return (req, res, next) => {
    if (req.method !== "POST" || req.path !== AOI_WELLS_PATH) return next();
    const parameters = (req.body as { parameters?: Record<string, unknown> } | undefined)?.parameters;
    const check = validateSavedAoi(textOf(parameters?.aoi_wkt));
    if (!check.ok) return sendError(res, new HttpError(check.error, 400));
    next();
  };
}

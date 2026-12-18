// Which level the server runs at, and what it may write there.
//
//   deployed         the app on Databricks Apps (the platform sets DATABRICKS_APP_PORT): nothing extra is shown, nothing is blocked
//   local-live       the real server on a laptop against a workspace (gbx-app-dev.sh --live): the developer's own identity, not the app's
//   local-fixtures   the fixture server (pnpm dev:fixtures): fakes and committed tiles
//
// A local live run is read-only unless it was started with --allow-writes: STRATA_LOCAL_READONLY=1 turns every write to the workspace into a 403
// that says why. The writes are the ones listed in BLOCKED_WRITES; each is also refused where it is made (the Lakebase save, the replay, the
// recording root), so a route added later that skips the guard still cannot write.
import type express from "express";
import { ReadOnlyError } from "./http.js";

export type StrataMode = "deployed" | "local-live" | "local-fixtures";

export interface ModeInfo {
  mode: StrataMode;
  /** Local live only: writes to the workspace are refused. */
  readOnly: boolean;
}

export function modeOf(env: Record<string, string | undefined>): ModeInfo {
  const given = env.STRATA_MODE;
  // Databricks Apps always sets DATABRICKS_APP_PORT: a server without it, and without a mode named, runs on a laptop against a workspace.
  const mode: StrataMode = given === "local-live" || given === "local-fixtures" ? given : env.DATABRICKS_APP_PORT ? "deployed" : "local-live";
  return { mode, readOnly: mode === "local-live" && env.STRATA_LOCAL_READONLY === "1" };
}

/** What a read-only local live run refuses: the routes that write to the workspace, and what each would have written. */
export const BLOCKED_WRITES: readonly { method: "POST"; path: string; what: string }[] = [
  { method: "POST", path: "/api/lakebase/aoi", what: "Saving an AOI to Lakebase" },
  { method: "POST", path: "/api/replay/start", what: "The replay, which writes gauge readings into the telemetry table through Zerobus," },
  { method: "POST", path: "/api/rehearse/start", what: "Recording a rehearsal to the data volume" },
];

/** The sentence a blocked write answers with, and the toast shows. */
export function readOnlyMessage(what: string): string {
  return `${what} is off: local live is read-only, and it runs as you, not as the app. Restart with --allow-writes to allow it.`;
}

/** The refusal a write path throws where the write would be made, behind the route guard. */
export function readOnlyError(what: string): ReadOnlyError {
  return new ReadOnlyError(readOnlyMessage(what));
}

/** 403 for each blocked write while the run is read-only; every other request passes. */
export function readOnlyGuard(info: ModeInfo): express.RequestHandler {
  return (req, res, next) => {
    if (!info.readOnly) return next();
    const path = req.path.replace(/\/+$/, "");
    const hit = BLOCKED_WRITES.find((b) => b.method === req.method && b.path === path);
    if (!hit) return next();
    res.status(403).json({ error: readOnlyMessage(hit.what), readOnly: true, blocked: hit.path });
  };
}

/** GET /api/mode: what the header chip reads. */
export function registerModeRoute(app: express.Application, info: ModeInfo): void {
  app.get("/api/mode", (_req, res) => {
    res.setHeader("Cache-Control", "no-store");
    res.json(info);
  });
}

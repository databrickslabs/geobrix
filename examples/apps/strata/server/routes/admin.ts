// The app's own maintenance routes. Today: empty every cache the server keeps, so a rebuilt tileset, table or recording shows without a restart.
//
//   POST /api/admin/cache/clear     empties every cache in the registry (cache/registry.ts) and says what it dropped
//
// It sits behind whatever protects every other route (on Databricks Apps the platform's sign-in in front of the app), and it is idempotent: a second call
// finds the caches empty and reports zeros. It does no I/O of its own, so it is cheap. Recorded mode lets it through (see ADMIN_POSTS in rehearse.ts): it
// changes nothing but the server's memory.
import type express from "express";
import { appCaches, type CacheRegistry } from "../cache/registry.js";

export const CACHE_CLEAR_PATH = "/api/admin/cache/clear";

export function registerAdminRoutes(app: express.Application, registry: CacheRegistry = appCaches): void {
  app.post(CACHE_CLEAR_PATH, async (_req, res) => {
    const report = await registry.clearAll();
    res.setHeader("Cache-Control", "no-store");
    res.json({ ok: report.caches.every((c) => !c.error), clearedAt: new Date().toISOString(), ...report });
  });
}

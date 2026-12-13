import { existsSync, readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import type express from "express";
import { parse } from "yaml";

const here = path.dirname(fileURLToPath(import.meta.url));

/** Where the optional private content lives: a folder that is not in the repository. */
export const PRIVATE_DIR = path.resolve(here, "../../content/private");

export interface PrivateOptions {
  dir?: string;
  /** Whether this deployment may show private content: STRATA_PRIVATE_CONTENT=1, set only on the target that may. */
  enabled?: boolean;
}

/**
 * The optional private roadmap: `content/private/roadmap.yaml`, served only where the target says private content is on
 * (STRATA_PRIVATE_CONTENT=1) and the file is there. With either missing the answer is an empty 204, so the app has no such step.
 */
export function registerPrivateRoutes(app: express.Application, opts: PrivateOptions = {}): void {
  // STRATA_PRIVATE_DIR points a test server at a folder of its own; a deployment has the one folder.
  const dir = opts.dir ?? process.env.STRATA_PRIVATE_DIR ?? PRIVATE_DIR;
  const enabled = () => opts.enabled ?? process.env.STRATA_PRIVATE_CONTENT === "1";
  app.get("/api/strata/private/roadmap", (_req, res) => {
    const file = path.join(dir, "roadmap.yaml");
    if (!enabled() || !existsSync(file)) {
      // Nothing to serve: an empty answer, not an error, so a browser logs nothing for an app that has no private content.
      res.status(204).end();
      return;
    }
    try {
      res.setHeader("cache-control", "no-store");
      res.json(parse(readFileSync(file, "utf8")));
    } catch {
      res.status(204).end();
    }
  });
}

import type { Row } from "./client";

// The recorded results (fixtures/queries/<key>.json), bundled so the Recorded switch needs no server.
const files = import.meta.glob("../../../fixtures/queries/*.json", { eager: true, import: "default" }) as Record<string, Row[]>;

export const recorded: Record<string, Row[]> = Object.fromEntries(
  Object.entries(files).map(([p, rows]) => [p.replace(/^.*\/([^/]+)\.json$/, "$1"), rows]),
);

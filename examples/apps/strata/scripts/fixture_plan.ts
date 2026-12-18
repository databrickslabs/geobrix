// The tiles the fixture archives must hold, for `fixtures_from_tiles.py`: reads `{ "<tileset>": { minzoom, maxzoom, tileSize } }` from stdin (the real archives' headers)
// and prints `{ tiles: { <tileset>: { <z>: ["x/y"] } }, frames: { <tileset>: [[w, s, e, n]] }, needs: <count> }`. The rule is in client/src/map/fixturePlan.ts.
import { existsSync, readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { parse } from "yaml";
import { fixtureNeeds, planOf, REACHES, STAGES, type ArchiveInfo, type ClipNeeds } from "../client/src/map/fixturePlan";
import type { Act } from "../client/src/shell/types";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const acts = (parse(readFileSync(path.join(root, "content", "acts.yaml"), "utf8")) as { acts: Act[] }).acts;
const archives = JSON.parse(readFileSync(0, "utf8")) as Record<string, ArchiveInfo>;
const clipFile = path.join(root, "fixtures", "clip_needs.json");
const clip = (existsSync(clipFile) ? JSON.parse(readFileSync(clipFile, "utf8")) : {}) as ClipNeeds;
process.stdout.write(JSON.stringify({ ...planOf(acts, archives, clip), stages: STAGES, reaches: REACHES, needs: fixtureNeeds(acts, archives, clip).length }));

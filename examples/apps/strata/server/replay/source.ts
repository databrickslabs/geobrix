// The replay fixture: one JSON reading per line, in time order, from a Volume folder (or a local file in development).
// The land and telemetry tasks write /Volumes/<catalog>/<schema>/<volume>/replay/usgs_<date>.jsonl.
import { readFile, readdir } from "node:fs/promises";
import path from "node:path";

/** One recorded reading of a gauge. */
export interface ReplayLine {
  gauge_id: string;
  ts: string;
  lon: number;
  lat: number;
  parameter: string;
  unit: string;
  value: number;
  site_name: string;
}

const STRING_FIELDS = ["gauge_id", "ts", "parameter", "unit", "site_name"] as const;
const NUMBER_FIELDS = ["lon", "lat", "value"] as const;

function isLine(v: unknown): v is ReplayLine {
  if (!v || typeof v !== "object") return false;
  const o = v as Record<string, unknown>;
  return STRING_FIELDS.every((k) => typeof o[k] === "string") && NUMBER_FIELDS.every((k) => typeof o[k] === "number" && Number.isFinite(o[k] as number));
}

/** The readings of a JSONL text. A line that is not JSON or lacks a field is skipped and counted. */
export function parseReplayJsonl(text: string): { lines: ReplayLine[]; skipped: number } {
  const lines: ReplayLine[] = [];
  let skipped = 0;
  for (const raw of text.split("\n")) {
    const t = raw.trim();
    if (!t) continue;
    try {
      const v: unknown = JSON.parse(t);
      if (isLine(v)) lines.push({ gauge_id: v.gauge_id, ts: v.ts, lon: v.lon, lat: v.lat, parameter: v.parameter, unit: v.unit, value: v.value, site_name: v.site_name });
      else skipped++;
    } catch {
      skipped++;
    }
  }
  return { lines, skipped };
}

/** The newest `usgs_*.jsonl` of a folder listing: the date in the name sorts as text. */
export function pickReplayFile(names: string[]): string | undefined {
  return names.filter((n) => /^usgs_.+\.jsonl$/.test(n)).sort().pop();
}

/** Where the readings are read from: the Files API of a workspace (a Volume path), or a local folder. */
export interface ReplaySource {
  /** The path of the file in use, for the status line. */
  describe(): string;
  read(): Promise<string>;
}

export interface FilesApiDeps {
  host: string;
  authHeaders: () => Promise<Headers>;
  fetch?: typeof fetch;
}

const enc = (p: string) => p.split("/").map(encodeURIComponent).join("/");

/** The newest replay file in `<dir>` on a Volume, listed with the Files API. */
async function newestOnVolume(deps: FilesApiDeps, dir: string): Promise<string> {
  const doFetch = deps.fetch ?? fetch;
  const res = await doFetch(`${deps.host}/api/2.0/fs/directories${enc(dir)}`, { headers: await deps.authHeaders() });
  if (!res.ok) throw new Error(`cannot list the replay folder ${dir} (${res.status})`);
  const body = (await res.json()) as { contents?: { name?: string; is_directory?: boolean }[] };
  const name = pickReplayFile((body.contents ?? []).filter((c) => !c.is_directory).map((c) => c.name ?? ""));
  if (!name) throw new Error(`no usgs_*.jsonl in ${dir}`);
  return `${dir.replace(/\/$/, "")}/${name}`;
}

/**
 * The replay file: `file` when it is named (STRATA_REPLAY_FILE), else the newest `usgs_*.jsonl` of `<volumeDir>/replay`.
 * A path under /Volumes is read with the Files API; any other path is a local file.
 */
export function volumeReplaySource(opts: { file?: string; volumeDir?: string; api?: FilesApiDeps }): ReplaySource {
  let resolved: string | undefined;
  return {
    describe: () => resolved ?? opts.file ?? (opts.volumeDir ? `${opts.volumeDir}/replay/usgs_*.jsonl` : "(not set)"),
    async read() {
      let file = opts.file;
      if (!file && opts.volumeDir) {
        if (!opts.api) throw new Error("the replay folder is on a Volume, but no workspace credentials are set");
        file = await newestOnVolume(opts.api, `${opts.volumeDir.replace(/\/$/, "")}/replay`);
      }
      if (!file) throw new Error("no replay file: set STRATA_REPLAY_FILE or STRATA_DATA_VOLUME");
      resolved = file;
      if (!file.startsWith("/Volumes/")) return readFile(file, "utf8");
      if (!opts.api) throw new Error("the replay file is on a Volume, but no workspace credentials are set");
      const doFetch = opts.api.fetch ?? fetch;
      const res = await doFetch(`${opts.api.host}/api/2.0/fs/files${enc(file)}`, { headers: await opts.api.authHeaders() });
      if (!res.ok) throw new Error(`cannot read the replay file ${file} (${res.status})`);
      return res.text();
    },
  };
}

/** A local folder holding `usgs_*.jsonl`, for `pnpm dev:fixtures`. */
export async function localReplayFile(dir: string): Promise<string | undefined> {
  const name = pickReplayFile(await readdir(dir));
  return name ? path.join(dir, name) : undefined;
}

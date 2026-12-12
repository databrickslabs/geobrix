// Where recordings are kept: <root>/<name>/<files>. On a Volume (the Files API, as the app's own identity) or on a local
// disk (development, tests, and the committed end-to-end fixture).
import { mkdir, readFile, readdir, rm, stat, writeFile } from "node:fs/promises";
import path from "node:path";
import type { RecFs } from "./recorder.js";

export interface RecRoot {
  /** Where recordings are kept, for the status line. */
  describe(): string;
  open(name: string): RecFs;
  /** The names of the recordings in the root. */
  names(): Promise<string[]>;
}

export function localRoot(dir: string): RecRoot {
  return {
    describe: () => dir,
    open(name) {
      const d = path.join(dir, name);
      return {
        async list() {
          const names = await readdir(d).catch((e: NodeJS.ErrnoException) => {
            if (e.code === "ENOENT") return [] as string[];
            throw e;
          });
          return Promise.all(names.map(async (n) => ({ name: n, size: (await stat(path.join(d, n))).size })));
        },
        async read(n) {
          return readFile(path.join(d, n), "utf8").catch((e: NodeJS.ErrnoException) => {
            if (e.code === "ENOENT") return null;
            throw e;
          });
        },
        async write(n, data) {
          await mkdir(d, { recursive: true });
          await writeFile(path.join(d, n), data);
        },
        async clear() {
          await rm(d, { recursive: true, force: true });
        },
      };
    },
    async names() {
      const entries = await readdir(dir, { withFileTypes: true }).catch((e: NodeJS.ErrnoException) => {
        if (e.code === "ENOENT") return [];
        throw e;
      });
      return entries.filter((e) => e.isDirectory()).map((e) => e.name).sort();
    },
  };
}

export interface FilesApi {
  host: string;
  authHeaders: () => Promise<Headers>;
  fetch?: typeof fetch;
}

const enc = (p: string) => p.split("/").map(encodeURIComponent).join("/");

interface DirEntry {
  name?: string;
  is_directory?: boolean;
  file_size?: number;
}

/** A folder on a Volume, through the Files API. */
export function filesApiRoot(api: FilesApi, dir: string): RecRoot {
  const base = dir.replace(/\/+$/, "");
  const doFetch = api.fetch ?? fetch;
  const url = (kind: "files" | "directories", p: string) => `${api.host.replace(/\/$/, "")}/api/2.0/fs/${kind}${enc(p)}`;

  async function listDir(p: string): Promise<DirEntry[] | null> {
    const out: DirEntry[] = [];
    let token: string | undefined;
    do {
      const res = await doFetch(`${url("directories", p)}${token ? `?page_token=${encodeURIComponent(token)}` : ""}`, { headers: await api.authHeaders() });
      if (res.status === 404) return null;
      if (!res.ok) throw new Error(`cannot list ${p} (${res.status})`);
      const body = (await res.json()) as { contents?: DirEntry[]; next_page_token?: string };
      out.push(...(body.contents ?? []));
      token = body.next_page_token || undefined;
    } while (token);
    return out;
  }

  return {
    describe: () => base,
    open(name) {
      const d = `${base}/${name}`;
      let made = false;
      return {
        async list() {
          return ((await listDir(d)) ?? []).filter((e) => !e.is_directory).map((e) => ({ name: e.name ?? "", size: e.file_size ?? 0 }));
        },
        async read(n) {
          const res = await doFetch(url("files", `${d}/${n}`), { headers: await api.authHeaders() });
          if (res.status === 404) return null;
          if (!res.ok) throw new Error(`cannot read ${d}/${n} (${res.status})`);
          return res.text();
        },
        async write(n, data) {
          if (!made) {
            const r = await doFetch(url("directories", d), { method: "PUT", headers: await api.authHeaders() });
            if (!r.ok) throw new Error(`cannot create ${d} (${r.status})`);
            made = true;
          }
          const headers = await api.authHeaders();
          headers.set("Content-Type", "application/octet-stream");
          const res = await doFetch(`${url("files", `${d}/${n}`)}?overwrite=true`, { method: "PUT", headers, body: data });
          if (!res.ok) throw new Error(`cannot write ${d}/${n} (${res.status})`);
        },
        async clear() {
          for (const e of (await listDir(d)) ?? []) {
            if (e.is_directory || !e.name) continue;
            const res = await doFetch(url("files", `${d}/${e.name}`), { method: "DELETE", headers: await api.authHeaders() });
            if (!res.ok && res.status !== 404) throw new Error(`cannot remove ${d}/${e.name} (${res.status})`);
          }
          made = false;
        },
      };
    },
    async names() {
      return ((await listDir(base)) ?? []).filter((e) => e.is_directory && e.name).map((e) => e.name as string).sort();
    },
  };
}

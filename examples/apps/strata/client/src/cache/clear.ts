// "Clear cache": what the footer's menu runs. In this order:
//   1. the server empties every cache it keeps (POST /api/admin/cache/clear). A server that does not answer does not stop the rest: the page's own caches are
//      still cleared, and the result says the server's were not;
//   2. the cache epoch changes, so every tile and archive URL is new to the browser's HTTP cache;
//   3. the page's own caches are emptied (clientCaches): what the layer loader held, MapLibre's tiles (every source reloads from the new URLs), the open archives,
//      and the app's localStorage keys but for the theme and the presenter's settings.
import { cacheApi, type CacheApi, type ServerCacheReport } from "../api";
import { cacheEpoch, type CacheEpoch } from "./epoch";
import { clientCaches, type ClearedClientCache, type ClientCacheRegistry } from "./registry";
import "./storage";

export interface ClearOutcome {
  /** The server's report; null when it could not be reached. */
  server: ServerCacheReport | null;
  serverError: string | null;
  client: ClearedClientCache[];
  epoch: string;
}

export interface ClearDeps {
  api?: Pick<CacheApi, "clear">;
  epoch?: Pick<CacheEpoch, "bump">;
  caches?: Pick<ClientCacheRegistry, "clearAll">;
}

export async function clearAppCache({ api = cacheApi, epoch = cacheEpoch, caches = clientCaches }: ClearDeps = {}): Promise<ClearOutcome> {
  let server: ServerCacheReport | null = null;
  let serverError: string | null = null;
  try {
    server = await api.clear();
  } catch (e) {
    serverError = e instanceof Error ? e.message : String(e);
  }
  const next = epoch.bump();
  const client = caches.clearAll();
  return { server, serverError, client, epoch: next };
}

const plural = (n: number, one: string, many: string) => `${n} ${n === 1 ? one : many}`;

/** What the toast says: what was cleared, with counts. */
export function outcomeText(o: ClearOutcome): string {
  const serverPart = o.server
    ? `Server: ${plural(o.server.total, "entry", "entries")} in ${plural(o.server.caches.length, "cache", "caches")}${o.server.ok ? "" : " (some failed)"}`
    : `Server: not cleared (${o.serverError ?? "no answer"})`;
  const counted = o.client.reduce((s, c) => s + (c.cleared ?? 0), 0);
  const clientPart = `This browser: ${plural(counted, "entry", "entries")} in ${plural(o.client.length, "cache", "caches")}, tiles and sources reloaded`;
  return `${serverPart}. ${clientPart}.`;
}

/** Whether anything went wrong: the server did not answer, or a cache on either side failed. */
export function outcomeFailed(o: ClearOutcome): boolean {
  return o.server === null || !o.server.ok || o.client.some((c) => c.error);
}

// The cache epoch: a token added to every tile and archive URL the page asks for. The browser keeps a response by its URL, and the archive ranges the app serves
// are kept for ten minutes (`Cache-Control: max-age`), so a rebuilt tileset would not show until they expired. "Clear cache" changes the epoch, every URL is new to
// the browser, and the old responses are never asked for again. The epoch is kept in localStorage so a reload keeps the new URLs; before the first clear it is empty
// and the URLs carry no parameter at all.

export const EPOCH_KEY = "strata-cache-epoch";
/** The query parameter the epoch travels in. The server ignores it. */
export const EPOCH_PARAM = "ce";

interface StorageLike {
  getItem(key: string): string | null;
  setItem(key: string, value: string): void;
}

const TOKEN = /^[a-z0-9]{1,16}$/;

function safeStorage(): StorageLike | undefined {
  try {
    return window.localStorage;
  } catch {
    return undefined;
  }
}

export function makeCacheEpoch(storage: StorageLike | undefined = safeStorage(), now: () => number = () => Date.now()) {
  const saved = (() => {
    try {
      const v = storage?.getItem(EPOCH_KEY) ?? "";
      return TOKEN.test(v) ? v : "";
    } catch {
      return "";
    }
  })();
  let epoch = saved;
  const listeners = new Set<() => void>();
  return {
    /** The epoch now: empty until the first clear. */
    get: () => epoch,
    subscribe(cb: () => void) {
      listeners.add(cb);
      return () => {
        listeners.delete(cb);
      };
    },
    /** A new epoch: never equal to the one before, even for two clears in the same millisecond. */
    bump(): string {
      let next = now().toString(36);
      if (next === epoch) next = (now() + 1).toString(36);
      epoch = next;
      try {
        storage?.setItem(EPOCH_KEY, epoch);
      } catch {
        // Storage is blocked: the new URLs hold for this page only.
      }
      for (const l of listeners) l();
      return epoch;
    },
  };
}

export type CacheEpoch = ReturnType<typeof makeCacheEpoch>;

export const cacheEpoch: CacheEpoch = makeCacheEpoch();

/** `?ce=<epoch>` (or `&ce=` after a query), or nothing before the first clear. */
export function withEpoch(url: string, epoch: string = cacheEpoch.get()): string {
  if (!epoch) return url;
  return `${url}${url.includes("?") ? "&" : "?"}${EPOCH_PARAM}=${epoch}`;
}

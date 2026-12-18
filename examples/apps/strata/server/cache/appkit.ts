// AppKit's own query cache. The analytics plugin keeps every query result for an hour (in memory, or in Lakebase when the app has it), per user.
// It is AppKit's, not ours, but a presenter who clears the app's cache means this one too: a table rebuilt a minute ago must show in the next query.
import { CacheManager } from "@databricks/appkit";
import { appCaches, type CacheRegistry } from "./registry.js";

/** What `CacheManager` offers that clearing needs; a test stands in a fake. */
export interface ClearableCache {
  clear(): Promise<void>;
}

/** Registers AppKit's query cache. `get` is the manager of the running app; it throws until AppKit has started, and then nothing is cleared. */
export function registerAppkitCache(get: () => ClearableCache = () => CacheManager.getInstanceSync(), registry: CacheRegistry = appCaches): () => void {
  return registry.register("appkit.query-cache", "AppKit's analytics query results (kept an hour per user); AppKit does not say how many", async () => {
    await get().clear();
    return null;
  });
}

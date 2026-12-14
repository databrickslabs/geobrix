import { AsyncLocalStorage } from "node:async_hooks";

/**
 * How soon a tile is wanted, as the page says it: `view` is a tile of the view at the zoom the map draws (what the viewer is waiting for), `near` a tile just
 * outside it at that zoom, `later` everything else (another zoom, a frame that is not shown). A request that says nothing is `view`: a client that does not
 * know the header is never made to wait.
 */
export type TilePriority = "view" | "near" | "later";

/** From the most wanted to the least; a batch of one is held while any batch of an earlier one is on its way. */
export const PRIORITIES: readonly TilePriority[] = ["view", "near", "later"];

/** The request header that carries it: `x-strata-priority: near`. */
export const PRIORITY_HEADER = "x-strata-priority";

export function parsePriority(value: string | undefined | null): TilePriority {
  const v = value?.trim().toLowerCase();
  return v === "near" || v === "later" ? v : "view";
}

/** The rank of a priority: 0 is the first served. */
export const rankOf = (p: TilePriority): number => PRIORITIES.indexOf(p);

/** The priority of the request being served, for the reads deep in a call that is not handed it (the Files API queue). */
export const priorityContext = new AsyncLocalStorage<TilePriority>();
export const currentPriority = (): TilePriority => priorityContext.getStore() ?? "view";

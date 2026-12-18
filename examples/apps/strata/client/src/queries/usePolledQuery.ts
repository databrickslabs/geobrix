import { useEffect, useState } from "react";
import type { QueryClient } from "./client";
import { startPolling } from "./poll";
import type { Guard, QueryState } from "./useQuery";

/**
 * A query asked again every `intervalMs` while the panel is on screen. A failed ask keeps the rows of the last good
 * one and says what went wrong; the next ask is the retry. A new request id (the presenter moved on) stops the
 * polling it belongs to, and an answer that was still on its way is dropped.
 */
export function usePolledQuery(client: QueryClient, key: string, params: Record<string, string | number> | undefined, guard: Guard, intervalMs: number): QueryState {
  const [state, setState] = useState<QueryState>({ status: "loading", rows: [], source: null });
  const paramsKey = JSON.stringify(params ?? {});
  const { requestId } = guard;
  useEffect(() => {
    return startPolling(async (signal) => {
      try {
        const r = await client.run(key, params, signal);
        if (!signal.aborted) setState({ status: "ready", rows: r.rows, source: r.source });
      } catch (e) {
        if (!signal.aborted) setState((s) => ({ status: "error", rows: s.rows, source: null, error: e instanceof Error ? e.message : String(e) }));
      }
    }, intervalMs);
    // `params` is covered by `paramsKey`.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [client, key, paramsKey, requestId, intervalMs]);
  return state;
}

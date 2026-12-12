import { useEffect, useState } from "react";
import type { QueryClient, ResultSource, Row } from "./client";

export interface Guard {
  requestId: number;
  isCurrent: (requestId: number) => boolean;
}

export type QueryState =
  | { status: "loading"; rows: Row[]; source: null }
  | { status: "ready"; rows: Row[]; source: ResultSource }
  | { status: "error"; rows: Row[]; source: null; error: string };

/**
 * Runs a query for the step in view. A result that arrives after the presenter moved on (its request id is no
 * longer current) is dropped, so a slow query can never paint over the newer step.
 */
export function useQuery(client: QueryClient, key: string, params: Record<string, string | number> | undefined, guard: Guard): QueryState {
  const [state, setState] = useState<QueryState>({ status: "loading", rows: [], source: null });
  const paramsKey = JSON.stringify(params ?? {});
  const { requestId, isCurrent } = guard;
  useEffect(() => {
    const ac = new AbortController();
    let live = true;
    client
      .run(key, params, ac.signal)
      .then((r) => {
        if (live && isCurrent(requestId)) setState({ status: "ready", rows: r.rows, source: r.source });
      })
      .catch((e: unknown) => {
        if (live && isCurrent(requestId)) setState({ status: "error", rows: [], source: null, error: e instanceof Error ? e.message : String(e) });
      });
    return () => {
      live = false;
      ac.abort();
    };
    // `params` is covered by `paramsKey`.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [client, key, paramsKey, requestId, isCurrent]);
  return state;
}

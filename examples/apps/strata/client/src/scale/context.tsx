import { createContext, useContext, useMemo, type ReactNode } from "react";
import type { QueryClient } from "../queries/client";
import { useQuery } from "../queries/useQuery";
import { buildScale, EMPTY_SCALE, sizeText, type ScaleModel } from "./model";

export const ScaleCtx = createContext<ScaleModel>(EMPTY_SCALE);
// Read once for the whole talk: the numbers are precomputed, so a step change does not ask again.
const ONCE = { requestId: 0 };

export function ScaleProvider({ queries, children }: { queries: QueryClient; children: ReactNode }) {
  const stats = useQuery(queries, "scale_stats", undefined, ONCE);
  const summary = useQuery(queries, "scale_summary", undefined, ONCE);
  const runs = useQuery(queries, "bigger_runs", undefined, ONCE);
  const costs = useQuery(queries, "scale_cost", undefined, ONCE);
  const model = useMemo(() => buildScale(stats.rows, summary.rows, runs.rows, costs.rows), [stats.rows, summary.rows, runs.rows, costs.rows]);
  return <ScaleCtx.Provider value={model}>{children}</ScaleCtx.Provider>;
}

export const useScale = (): ScaleModel => useContext(ScaleCtx);

/** The size words for a key, from the model. */
export function useSize(key: string): string {
  return sizeText(useScale(), key);
}

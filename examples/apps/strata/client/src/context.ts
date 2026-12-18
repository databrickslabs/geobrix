import { createContext, useContext } from "react";
import type { TileSource } from "./shell/Footer";
import type { QueryClient } from "./queries/client";
import type { Guard } from "./queries/useQuery";
import type { GaugeState } from "./map/useGauges";
import type { Act } from "./shell/types";

/** What the panels need from the app: the query client, the stale-request guard and the tile source in force. */
export interface StrataContext {
  queries: QueryClient;
  guard: Guard;
  tileSource: TileSource;
  /** The live gauge dots and when the newest reading arrived. */
  gauges: GaugeState;
}

export const StrataCtx = createContext<StrataContext | null>(null);

export function useStrata(): StrataContext {
  const v = useContext(StrataCtx);
  if (!v) throw new Error("useStrata needs a StrataCtx provider");
  return v;
}

/** The talk as the cut shows it (shell/cut.ts): the scenario lists these topics. Null outside the app: the whole script. */
export const ShownCtx = createContext<Act[] | null>(null);

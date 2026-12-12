import { useEffect, useState } from "react";
import type { QueryClient } from "../queries/client";
import { startPolling } from "../queries/poll";
import { EMPTY_FRAME, nextFrame, toReadings, type GaugeFrame } from "./liveGauges";

/**
 * How often to ask for the latest readings in a step: every 2 s in the telemetry act, where the dots are the point;
 * slowly where the dots only decorate the map; not at all where another act is measuring something else
 * (the engine act's burst must not share the warehouse with a poll), or the gauges layer is off.
 */
export function gaugePollMs(actId: string, layers: string[]): number | null {
  if (!layers.includes("gauges")) return null;
  if (actId === "telemetry") return 2000;
  if (actId === "hook" || actId === "agent") return 15_000;
  return null;
}

export interface GaugeState {
  frame: GaugeFrame;
  /** The last poll failed; the dots keep their last positions. */
  error: string | null;
  source: "live" | "recorded" | null;
}

/**
 * The live gauge dots: the latest readings, asked every `intervalMs` (not at all for null). The frame is kept when polling
 * stops, so the dots are still there when the presenter comes back. Each answer is dropped if the polling it came
 * from has been stopped (a step change), so a late answer never paints over a newer one.
 */
export function useGauges(client: QueryClient, intervalMs: number | null): GaugeState {
  const [state, setState] = useState<GaugeState>({ frame: EMPTY_FRAME, error: null, source: null });
  useEffect(() => {
    if (intervalMs === null) return;
    return startPolling(async (signal) => {
      try {
        const r = await client.run("latest_readings", undefined, signal);
        if (signal.aborted) return;
        setState((s) => ({ frame: nextFrame(s.frame, toReadings(r.rows), performance.now()), error: null, source: r.source }));
      } catch (e) {
        if (signal.aborted) return;
        setState((s) => ({ ...s, error: e instanceof Error ? e.message : String(e) }));
      }
    }, intervalMs);
  }, [client, intervalMs]);
  return state;
}

/** A clock that ticks every second, for the counters that count up. */
export function useNow(intervalMs = 1000): number {
  const [now, setNow] = useState(() => Date.now());
  useEffect(() => {
    const t = window.setInterval(() => setNow(Date.now()), intervalMs);
    return () => window.clearInterval(t);
  }, [intervalMs]);
  return now;
}

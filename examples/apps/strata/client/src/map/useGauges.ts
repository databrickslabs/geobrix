import { useEffect, useState } from "react";
import type { QueryClient } from "../queries/client";
import { startPolling } from "../queries/poll";
import { EMPTY_FRAME, mergeReadings, nextFrame, toReadings, type GaugeFrame, type GaugeReading } from "./liveGauges";

/** A query to ask for the dots, and how often. */
export interface GaugeSource {
  key: "latest_readings" | "gauges_latest_dots";
  ms: number;
}

/**
 * Where a step gets its dots. The telemetry act reads the Zerobus table every 2 s, so a dot lights when its record
 * lands, over the serving table's history every 15 s, so the gauges that have no reading yet are on the map. Nothing is
 * polled where another act is measuring something
 * (the engine act's burst must not share a warehouse with a poll), or where the gauges layer is off. Where the gauges are added to another step, only the history is read.
 */
export function gaugePolling(actId: string, layers: readonly string[]): { live?: GaugeSource; history?: GaugeSource } | null {
  if (!layers.includes("gauges")) return null;
  if (actId === "telemetry") return { live: { key: "latest_readings", ms: 2000 }, history: { key: "gauges_latest_dots", ms: 15_000 } };
  // Anywhere else the gauges are on the map because the presenter added them (+ Layers) or the Genie Agent turned them on: the serving table's last readings are enough.
  return actId === "engines" ? null : { history: { key: "gauges_latest_dots", ms: 15_000 } };
}

export interface GaugeState {
  frame: GaugeFrame;
  /** The last poll failed; the dots keep their last positions. */
  error: string | null;
  source: "live" | "recorded" | null;
}

/**
 * The live gauge dots. `polling` says what to ask and how often (null: nothing). Both answers are folded into one
 * frame, the live readings over the history. The frame is kept when polling stops, so the dots are still there when the
 * presenter comes back; a change of source keeps the dots but pulses none on its first answer. Each answer is dropped
 * if the polling it came from has been stopped (a step change), so a late answer never paints over a newer one.
 */
export function useGauges(client: QueryClient, polling: ReturnType<typeof gaugePolling>): GaugeState {
  const [state, setState] = useState<GaugeState>({ frame: EMPTY_FRAME, error: null, source: null });
  const liveKey = polling?.live?.key;
  const liveMs = polling?.live?.ms;
  const historyKey = polling?.history?.key;
  const historyMs = polling?.history?.ms;
  useEffect(() => {
    if (!historyKey && !liveKey) return;
    let history: GaugeReading[] = [];
    let live: GaugeReading[] = [];
    // A new source: the dots stay, and the first answer of it is not news.
    setState((s) => ({ ...s, frame: { ...s.frame, polls: 0 } }));
    const poll = (key: string, take: (rows: GaugeReading[]) => void) => (signal: AbortSignal) =>
      client
        .run(key, undefined, signal)
        .then((r) => {
          if (signal.aborted) return;
          take(toReadings(r.rows));
          setState((s) => ({ frame: nextFrame(s.frame, mergeReadings(history, live), performance.now()), error: null, source: r.source }));
        })
        .catch((e: unknown) => {
          if (signal.aborted) return;
          setState((s) => ({ ...s, error: e instanceof Error ? e.message : String(e) }));
        });
    const stops: (() => void)[] = [];
    if (historyKey && historyMs) stops.push(startPolling(poll(historyKey, (r) => (history = r)), historyMs));
    if (liveKey && liveMs) stops.push(startPolling(poll(liveKey, (r) => (live = r)), liveMs));
    return () => stops.forEach((stop) => stop());
  }, [client, liveKey, liveMs, historyKey, historyMs]);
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

// What the engine panel has measured, kept for the session: stepping to the map and back does not lose the numbers.
import type { BurstResult, ScreenResult } from "../api";
import type { AoiName } from "../aoi";

export interface EngineResults {
  /** `aoi` names the lease it ran for; `drawn` says it ran for an area drawn on the map. */
  dbsql: (ScreenResult & { at: number; aoi?: AoiName; drawn?: boolean }) | null;
  rt: (BurstResult & { at: number; aoi?: AoiName; drawn?: boolean }) | null;
  lakebase: { aoiId: number; name: string; count: number; ms: number; at: number } | null;
}

export const EMPTY_RESULTS: EngineResults = { dbsql: null, rt: null, lakebase: null };

/** A small external store, so the panel (and anything else that wants the numbers) can subscribe. */
export class ResultsStore {
  private value: EngineResults = EMPTY_RESULTS;
  private listeners = new Set<() => void>();

  subscribe = (fn: () => void): (() => void) => {
    this.listeners.add(fn);
    return () => this.listeners.delete(fn);
  };

  get = (): EngineResults => this.value;

  set<K extends keyof EngineResults>(key: K, v: EngineResults[K]): void {
    this.value = { ...this.value, [key]: v };
    this.listeners.forEach((l) => l());
  }

  reset(): void {
    this.value = EMPTY_RESULTS;
    this.listeners.forEach((l) => l());
  }
}

export const engineResults = new ResultsStore();

/** The widths of the latency bars, on a log scale from 1 ms to 10 s so a 10 ms lookup and a 2 s report both show. */
export const BAR_MIN_MS = 1;
export const BAR_MAX_MS = 10_000;

export function barWidth(ms: number): number {
  if (!Number.isFinite(ms) || ms <= BAR_MIN_MS) return 1;
  const w = (Math.log10(ms / BAR_MIN_MS) / Math.log10(BAR_MAX_MS / BAR_MIN_MS)) * 100;
  return Math.min(100, Math.max(1, Math.round(w * 10) / 10));
}

/** "850 ms", "2.4 s", "12 ms", "4.2 ms" */
export function formatMs(ms: number): string {
  if (ms >= 1000) return `${(ms / 1000).toFixed(ms >= 10_000 ? 0 : 1)} s`;
  if (ms >= 10) return `${Math.round(ms)} ms`;
  return `${ms.toFixed(1)} ms`;
}

// The live gauge dots: what a poll of the latest readings means for the map.
//
// A dot pulses when its reading's time changes, not when a poll comes back: the same reading twice is not news.
// The first poll draws the dots and pulses none, so opening the map does not light every gauge at once.
import { ScatterplotLayer } from "@deck.gl/layers";
import type { Row } from "../queries/client";
import { PALETTE, type MapTheme } from "./layers";

/** How long a pulse ring takes to grow and fade. */
export const PULSE_MS = 1400;

export interface GaugeReading {
  gauge_id: string;
  /** The time of the reading, in ms since the epoch. */
  ts: number;
  value: number | null;
  trend: string | null;
  lon: number;
  lat: number;
}

export interface GaugePoint extends GaugeReading {
  /** The clock time (performance.now) at which this gauge's reading last changed; null if it never did while watched. */
  pulseAt: number | null;
}

export interface GaugeFrame {
  points: GaugePoint[];
  /** The newest reading time of any gauge, in ms since the epoch. */
  maxTs: number | null;
  /** How many gauges changed in the last poll. */
  changed: number;
  /** The number of polls that have been folded in. */
  polls: number;
}

export const EMPTY_FRAME: GaugeFrame = { points: [], maxTs: null, changed: 0, polls: 0 };

function toMs(v: unknown): number | null {
  if (v instanceof Date) return v.getTime();
  if (typeof v === "number") return Number.isFinite(v) ? v : null;
  if (typeof v === "string") {
    const t = Date.parse(v);
    return Number.isNaN(t) ? null : t;
  }
  return null;
}

/** The rows of `latest_readings` as readings. A row with no time or no position is left out. */
export function toReadings(rows: Row[]): GaugeReading[] {
  const out: GaugeReading[] = [];
  for (const r of rows) {
    const ts = toMs(r.ts);
    // Number(null) is 0: a missing coordinate must not become a dot off the coast of Africa.
    const lon = r.lon == null ? NaN : Number(r.lon);
    const lat = r.lat == null ? NaN : Number(r.lat);
    if (ts === null || !Number.isFinite(lon) || !Number.isFinite(lat) || r.gauge_id == null) continue;
    const value = r.value == null ? null : Number(r.value);
    out.push({ gauge_id: String(r.gauge_id), ts, value: value !== null && Number.isFinite(value) ? value : null, trend: r.trend == null ? null : String(r.trend), lon, lat });
  }
  return out;
}

/**
 * The history (the serving table) under the live readings (the Zerobus table): a gauge with a live reading shows it,
 * keeping the history's trend when the live row has none yet; a gauge with none shows its history.
 */
export function mergeReadings(history: GaugeReading[], live: GaugeReading[]): GaugeReading[] {
  const byId = new Map(history.map((r) => [r.gauge_id, r]));
  for (const r of live) byId.set(r.gauge_id, { ...r, trend: r.trend ?? byId.get(r.gauge_id)?.trend ?? null });
  return [...byId.values()];
}

/** Folds a poll into the frame: a gauge whose reading time moved pulses at `now`; the others keep their pulse. */
export function nextFrame(prev: GaugeFrame, readings: GaugeReading[], now: number): GaugeFrame {
  const before = new Map(prev.points.map((p) => [p.gauge_id, p]));
  let changed = 0;
  const points: GaugePoint[] = readings.map((r) => {
    const old = before.get(r.gauge_id);
    if (prev.polls === 0 || !old) return { ...r, pulseAt: null };
    if (old.ts !== r.ts) {
      changed++;
      return { ...r, pulseAt: now };
    }
    return { ...r, pulseAt: old.pulseAt };
  });
  const maxTs = points.reduce<number | null>((m, p) => (m === null || p.ts > m ? p.ts : m), null);
  return { points, maxTs, changed, polls: prev.polls + 1 };
}

/** Seconds since the newest reading, never negative; null before any reading. */
export function freshnessSeconds(frame: GaugeFrame, nowMs: number): number | null {
  return frame.maxTs === null ? null : Math.max(0, (nowMs - frame.maxTs) / 1000);
}

/** The freshness as the screen says it: "3 s", "2 min 5 s", "4 h 10 min". */
export function formatAge(seconds: number | null): string {
  if (seconds === null) return "no readings yet";
  const s = Math.floor(seconds);
  if (s < 60) return `${s} s`;
  if (s < 3600) return `${Math.floor(s / 60)} min ${s % 60} s`;
  return `${Math.floor(s / 3600)} h ${Math.floor((s % 3600) / 60)} min`;
}

/** 0 at the moment of the pulse to 1 at its end; null when there is none or it is over. */
export function pulseProgress(pulseAt: number | null, now: number): number | null {
  if (pulseAt === null) return null;
  const p = (now - pulseAt) / PULSE_MS;
  return p >= 0 && p < 1 ? p : null;
}

/** Whether any dot is still pulsing at `now`, so the map knows to keep drawing. */
export function anyPulsing(frame: GaugeFrame, now: number): boolean {
  return frame.points.some((p) => pulseProgress(p.pulseAt, now) !== null);
}

type Rgb = [number, number, number];
const hex = (h: string): Rgb => [parseInt(h.slice(1, 3), 16), parseInt(h.slice(3, 5), 16), parseInt(h.slice(5, 7), 16)];

/** The colour of a dot by what its gauge is doing: falling is the warm one, rising the cool one. */
export function trendColor(trend: string | null, theme: MapTheme): Rgb {
  const p = PALETTE[theme];
  if (trend === "falling") return hex(p.coral);
  if (trend === "rising") return hex(p.blue);
  return hex(p.mint);
}

export interface GaugeDrawOptions {
  theme: MapTheme;
  /** Reduced motion: a pulse is a ring of fixed size for its duration, not a growing one. */
  reducedMotion?: boolean;
}

/** The deck.gl layers of a frame at `now`: the dots, and a ring around each gauge that has just changed. */
export function gaugeLayers(frame: GaugeFrame, now: number, { theme, reducedMotion = false }: GaugeDrawOptions): ScatterplotLayer[] {
  const edge: Rgb = theme === "light" ? [0x1d, 0x3a, 0x3d] : [0xf9, 0xf7, 0xf4];
  const rings = frame.points.flatMap((p) => {
    const t = pulseProgress(p.pulseAt, now);
    return t === null ? [] : [{ p, t }];
  });
  return [
    new ScatterplotLayer<GaugePoint>({
      id: "gauge-dots",
      data: frame.points,
      pickable: true,
      getPosition: (d) => [d.lon, d.lat],
      getRadius: 6,
      radiusUnits: "pixels",
      getFillColor: (d) => [...trendColor(d.trend, theme), 255],
      getLineColor: [...edge, 255],
      stroked: true,
      lineWidthMinPixels: 1.5,
      updateTriggers: { getFillColor: [theme] },
    }),
    new ScatterplotLayer<{ p: GaugePoint; t: number }>({
      id: "gauge-pulses",
      data: rings,
      getPosition: (d) => [d.p.lon, d.p.lat],
      getRadius: (d) => (reducedMotion ? 16 : 6 + d.t * 26),
      radiusUnits: "pixels",
      getLineColor: (d) => [...trendColor(d.p.trend, theme), Math.round(255 * (reducedMotion ? 0.8 : 1 - d.t))],
      stroked: true,
      filled: false,
      getLineWidth: 3,
      lineWidthUnits: "pixels",
      updateTriggers: { getRadius: [now], getLineColor: [now] },
    }),
  ];
}

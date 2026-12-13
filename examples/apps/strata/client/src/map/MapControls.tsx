import { useEffect, useRef } from "react";
import type { LayerSwitch } from "../shell/types";
import { CHANGE_PAIRS } from "./layers";

/** The layer an option shows at a flight. */
export const layerOf = (sw: LayerSwitch, option: string, year: number | undefined): string => (sw.options.find((o) => o.id === option)?.layer ?? "").replace("{year}", String(year ?? ""));

/** Every layer the switch can show: the step asks for all of them, and the switch hides all but one. */
export function switchLayers(sw: LayerSwitch): string[] {
  const out = new Set<string>();
  for (const o of sw.options) for (const y of sw.years?.length ? sw.years : [undefined]) out.add(o.layer.replace("{year}", String(y ?? "")));
  return [...out];
}

export interface SwitchChoice {
  option: string;
  year?: number;
}

/** The buttons of a layer switch: the choices, and the flights when it has them. A choice whose tiles are not made yet is there and says it is building. */
export function BandSwitch({ sw, choice, present, onChoice }: { sw: LayerSwitch; choice: SwitchChoice; present: (layer: string) => boolean; onChoice: (c: SwitchChoice) => void }) {
  return (
    <div className="map-switch" role="group" aria-label={sw.label} data-switch={choice.option} data-year={choice.year ?? ""}>
      <span className="ms-label">{sw.label}</span>
      <span className="ms-row">
        {sw.options.map((o) => {
          const here = present(layerOf(sw, o.id, choice.year));
          return (
            <button key={o.id} type="button" className="ms-btn" aria-pressed={choice.option === o.id} data-option={o.id} data-building={here ? undefined : "1"} onClick={() => onChoice({ ...choice, option: o.id })}>
              {o.label}
              {!here && <small> · building</small>}
            </button>
          );
        })}
      </span>
      {sw.years && sw.years.length > 1 && (
        <span className="ms-row" aria-label="Flight">
          {sw.years.map((y) => (
            <button key={y} type="button" className="ms-btn" aria-pressed={choice.year === y} data-year={y} onClick={() => onChoice({ ...choice, year: y })}>
              {y}
            </button>
          ))}
        </span>
      )}
    </div>
  );
}

export const FRAME_MS = 1100;

/**
 * The timelapse: a slider over every vintage that has tiles, play and pause, the year, and (where change polygons exist for the pair) a switch for them.
 * The frames are all on the map already, so a step of the slider shows tiles that are there.
 */
export function Timelapse({
  years,
  year,
  playing,
  onYear,
  onPlaying,
  changeOn,
  onChange,
  changeYears,
}: {
  years: number[];
  year: number | null;
  playing: boolean;
  onYear: (y: number) => void;
  onPlaying: (p: boolean) => void;
  changeOn: boolean;
  onChange: (on: boolean) => void;
  /** The flights a change overlay can be shown at, and the pair it is between. */
  changeYears: { pair: [number, number] } | null;
}) {
  const idx = year === null ? -1 : years.indexOf(year);
  const ref = useRef({ idx, years, onYear });
  ref.current = { idx, years, onYear };
  useEffect(() => {
    if (!playing || years.length < 2) return;
    const t = window.setInterval(() => {
      const r = ref.current;
      r.onYear(r.years[(Math.max(0, r.idx) + 1) % r.years.length]);
    }, FRAME_MS);
    return () => window.clearInterval(t);
  }, [playing, years.length]);
  if (years.length === 0) {
    return (
      <div className="map-timelapse" role="group" aria-label="Timelapse" data-building="1">
        <span className="ms-label">Every flight over Lease A</span>
        <span className="lg-note lg-building">building</span>
      </div>
    );
  }
  const canChange = changeYears !== null && year === changeYears.pair[1];
  return (
    <div className="map-timelapse" role="group" aria-label="Timelapse" data-year={year ?? ""} data-playing={playing ? "1" : undefined}>
      <button type="button" className="tl-play" aria-label={playing ? "Pause the timelapse" : "Play the timelapse"} aria-pressed={playing} onClick={() => onPlaying(!playing)}>
        {playing ? "❚❚" : "▶"}
      </button>
      <input
        className="tl-slider"
        type="range"
        min={0}
        max={years.length - 1}
        step={1}
        value={Math.max(0, idx)}
        aria-label="Flight year"
        aria-valuetext={String(year ?? "")}
        onChange={(e) => {
          onPlaying(false);
          onYear(years[Number(e.target.value)]);
        }}
      />
      <output className="tl-year" aria-live="off">
        {year ?? ""}
      </output>
      {changeYears && (
        <label className="tl-change" data-available={canChange ? "1" : undefined} title={canChange ? undefined : `New ground is between ${changeYears.pair[0]} and ${changeYears.pair[1]}`}>
          <input type="checkbox" checked={changeOn && canChange} disabled={!canChange} onChange={(e) => onChange(e.target.checked)} />
          New ground, {changeYears.pair[0]} to {changeYears.pair[1]}
        </label>
      )}
    </div>
  );
}

/** The pair of flights change polygons exist for, when both its flights are in the timelapse. */
export function changePairFor(years: number[]): { pair: [number, number] } | null {
  const p = CHANGE_PAIRS.find(([a, b]) => years.includes(a) && years.includes(b));
  return p ? { pair: p } : null;
}

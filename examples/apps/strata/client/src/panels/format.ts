export const fmtInt = (v: unknown): string => (v === null || v === undefined || v === "" ? "–" : Number(v).toLocaleString("en-US", { maximumFractionDigits: 0 }));
export const fmtNum = (v: unknown, digits = 1): string => (v === null || v === undefined ? "–" : Number(v).toLocaleString("en-US", { maximumFractionDigits: digits, minimumFractionDigits: digits }));
const to = (x: number, digits: number): number => Number(x.toFixed(digits));

/**
 * A time as the screen says it, in at most three digits and a unit so it always fits: "4.2 ms", "694 ms", "1.03 s", "12.4 s", "1.2 min", "1.5 h".
 * A value that rounds up into the next unit is said in that unit ("999.6 ms" is "1.00 s"), never as "1000 ms".
 */
export const fmtMs = (v: number | null): string => {
  if (v === null || !Number.isFinite(v)) return "–";
  const ms = Math.max(0, v);
  const whole = ms < 10 ? to(ms, 1) : Math.round(ms);
  if (whole < 1000) return whole < 10 ? `${whole.toFixed(1)} ms` : `${whole} ms`;
  const s = ms / 1000;
  const sec = s < 10 ? to(s, 2) : to(s, 1);
  if (sec < 60) return sec < 10 ? `${sec.toFixed(2)} s` : `${sec.toFixed(1)} s`;
  const m = s / 60;
  const min = m < 10 ? to(m, 1) : Math.round(m);
  if (min < 60) return min < 10 ? `${min.toFixed(1)} min` : `${min} min`;
  const h = m / 60;
  return h < 10 ? `${to(h, 1).toFixed(1)} h` : `${Math.round(h)} h`;
};

/**
 * A wait as a clock reads: whole seconds up to a minute ("3 s", "59 s"), minutes and seconds up to 10 minutes ("1 min 5 s", "9 min 59 s"), then whole minutes
 * ("12 min"), then hours and minutes ("1 h 5 min"). A zero part is left out ("1 min", "1 h"). Never a decimal: that reads as a measurement (`fmtMs` is for those).
 */
export const fmtElapsed = (v: number | null): string => {
  if (v === null || !Number.isFinite(v)) return "–";
  const total = Math.floor(Math.max(0, v) / 1000);
  if (total < 60) return `${total} s`;
  const min = Math.floor(total / 60);
  if (min < 10) return total % 60 ? `${min} min ${total % 60} s` : `${min} min`;
  if (min < 60) return `${min} min`;
  const h = Math.floor(min / 60);
  return min % 60 ? `${h} h ${min % 60} min` : `${h} h`;
};

/**
 * A count of tiles as the screen says it: whole with a thousands separator up to 9,999, then three digits and a unit: "12.3K", "123K", "1.2M", "1.0B".
 * A value that rounds up into the next unit is said in that unit ("999,999" is "1.0M"), never as "1000K".
 */
export const fmtTiles = (n: number): string => {
  if (!Number.isFinite(n)) return "–";
  if (n < 10_000) return Math.round(n).toLocaleString("en-US");
  const units: [number, string][] = [[1e3, "K"], [1e6, "M"], [1e9, "B"]];
  for (let i = 0; i < units.length; i++) {
    const [size, mark] = units[i];
    const x = n / size;
    const r = x < 100 ? to(x, 1) : Math.round(x);
    if (r >= 1000 && i < units.length - 1) continue;
    return `${r < 100 ? r.toFixed(1) : r}${mark}`;
  }
  return String(n);
};

/** The level-of-detail bands the pipeline cuts: band number to the zooms that use it. */
export const BAND_LABELS = ["z 5–7", "z 8–10", "z 11–13", "z 14+"] as const;

/**
 * The level-of-detail band a zoom draws from: the tiles of whole zoom levels are read, so 13.9 is still level 13. Band 0 is
 * z5 to z7, band 1 z8 to z10, band 2 z11 to z13 and band 3 z14 and up (the same edges as the pipeline's `BAND_ZOOMS`).
 */
export function bandOf(zoom: number): 0 | 1 | 2 | 3 {
  const level = Math.floor(zoom);
  return level <= 7 ? 0 : level <= 10 ? 1 : level <= 13 ? 2 : 3;
}

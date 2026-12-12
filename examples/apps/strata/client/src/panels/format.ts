export const fmtInt = (v: unknown): string => (v === null || v === undefined || v === "" ? "–" : Number(v).toLocaleString("en-US", { maximumFractionDigits: 0 }));
export const fmtNum = (v: unknown, digits = 1): string => (v === null || v === undefined ? "–" : Number(v).toLocaleString("en-US", { maximumFractionDigits: digits, minimumFractionDigits: digits }));
export const fmtMs = (v: number | null): string => (v === null ? "–" : v < 10 ? `${v.toFixed(1)} ms` : `${Math.round(v)} ms`);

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

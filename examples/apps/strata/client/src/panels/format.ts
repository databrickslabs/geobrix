export const fmtInt = (v: unknown): string => (v === null || v === undefined || v === "" ? "–" : Number(v).toLocaleString("en-US", { maximumFractionDigits: 0 }));
export const fmtNum = (v: unknown, digits = 1): string => (v === null || v === undefined ? "–" : Number(v).toLocaleString("en-US", { maximumFractionDigits: digits, minimumFractionDigits: digits }));
export const fmtMs = (v: number | null): string => (v === null ? "–" : v < 10 ? `${v.toFixed(1)} ms` : `${Math.round(v)} ms`);

/** The level-of-detail bands the pipeline cuts: band number to the zooms that use it. */
export const BAND_LABELS = ["z 5–7", "z 8–10", "z 11–13", "z 14+"] as const;

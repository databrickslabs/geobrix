/** A VARIANT payload as one line of JSON with spaces after the colons and commas, so it wraps in a table cell. */
export function payloadText(v: unknown): string {
  let value: unknown = v;
  if (typeof v === "string") {
    try {
      value = JSON.parse(v);
    } catch {
      return v;
    }
  }
  if (value === null || value === undefined) return "–";
  if (typeof value !== "object" || Array.isArray(value)) return JSON.stringify(value);
  const inner = Object.entries(value as Record<string, unknown>).map(([k, x]) => `${JSON.stringify(k)}: ${JSON.stringify(x)}`);
  return `{ ${inner.join(", ")} }`;
}

/** "3 s ago", "2 min ago", "4 h ago"; an unreadable time is a dash. */
export function agoText(ts: unknown, nowMs: number): string {
  const t = ts instanceof Date ? ts.getTime() : typeof ts === "string" || typeof ts === "number" ? new Date(ts).getTime() : NaN;
  if (Number.isNaN(t)) return "–";
  const s = Math.max(0, Math.floor((nowMs - t) / 1000));
  if (s < 60) return `${s} s ago`;
  if (s < 3600) return `${Math.floor(s / 60)} min ago`;
  return `${Math.floor(s / 3600)} h ago`;
}

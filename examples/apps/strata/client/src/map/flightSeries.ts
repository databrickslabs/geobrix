import { applyFlightYears, FLIGHT_SERIES } from "./layers";
import { seriesRootUrl } from "./pmtilesSource";

/**
 * The flights a series root names: its steps' tokens as years, oldest first, when the root counts in years and every token is a year. Anything else
 * (another unit, a token that is no year, no step) gives null, and the page keeps the flights it starts with.
 */
export function flightYearsOf(root: unknown): number[] | null {
  const time = (root as { time?: { tokens?: unknown; unit?: unknown } } | null)?.time;
  if (!time || time.unit !== "year" || !Array.isArray(time.tokens) || time.tokens.length === 0) return null;
  if (!time.tokens.every((t) => typeof t === "string" && /^\d{4}$/.test(t))) return null;
  return [...new Set((time.tokens as string[]).map(Number))].sort((a, b) => a - b);
}

/** How long the first render waits for the root: past it the page keeps the flights it starts with. */
export const ROOT_TIMEOUT_MS = 2000;

/**
 * Reads the root of the flights' series once and makes the map's true-colour layers its steps. Returns the years, or null when the root cannot be read or is not a
 * series of years (a server with no series folder yet answers 404): the seven flights the page starts with stay.
 */
export async function loadFlightYears(fetchFn: typeof fetch = fetch, timeoutMs: number = ROOT_TIMEOUT_MS): Promise<number[] | null> {
  try {
    const res = await fetchFn(seriesRootUrl(FLIGHT_SERIES), { headers: { accept: "application/json" }, signal: AbortSignal.timeout(timeoutMs) });
    if (!res.ok) return null;
    const years = flightYearsOf(await res.json());
    if (years) applyFlightYears(years);
    return years;
  } catch {
    return null;
  }
}

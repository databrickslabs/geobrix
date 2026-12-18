// Asking again and again while an act is live.

export interface PollTimers {
  setTimeout(fn: () => void, ms: number): unknown;
  clearTimeout(handle: unknown): void;
}

const realTimers: PollTimers = { setTimeout: (fn, ms) => window.setTimeout(fn, ms), clearTimeout: (h) => window.clearTimeout(h as number) };

/**
 * Runs `tick` now, and again `intervalMs` after each one ends: a slow answer delays the next ask and never overlaps it.
 * A tick that fails is not the end of the polling. The returned function stops it and aborts the tick in flight, so a
 * late answer can be told from a current one by its signal.
 */
export function startPolling(tick: (signal: AbortSignal) => Promise<void>, intervalMs: number, timers: PollTimers = realTimers): () => void {
  const ac = new AbortController();
  let handle: unknown;
  const loop = async () => {
    if (ac.signal.aborted) return;
    try {
      await tick(ac.signal);
    } catch {
      // The next ask is the retry.
    }
    if (!ac.signal.aborted) handle = timers.setTimeout(() => void loop(), intervalMs);
  };
  void loop();
  return () => {
    ac.abort();
    timers.clearTimeout(handle);
  };
}

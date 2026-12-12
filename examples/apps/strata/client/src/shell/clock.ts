/** Seconds since the page loaded, for the timer in the footer and the pace in the presenter menu. One clock for both, so they agree. */
let started = Date.now();
let elapsed = 0;
let timer: number | undefined;
const listeners = new Set<() => void>();

function tick(): void {
  elapsed = Math.floor((Date.now() - started) / 1000);
  for (const l of listeners) l();
}

export const clock = {
  subscribe(cb: () => void): () => void {
    listeners.add(cb);
    if (listeners.size === 1) {
      elapsed = Math.floor((Date.now() - started) / 1000);
      timer = window.setInterval(tick, 1000);
    }
    return () => {
      listeners.delete(cb);
      if (listeners.size === 0 && timer !== undefined) {
        window.clearInterval(timer);
        timer = undefined;
      }
    };
  },
  get: (): number => elapsed,
  /** For a test: start again from zero. */
  reset(): void {
    started = Date.now();
    elapsed = 0;
  },
};

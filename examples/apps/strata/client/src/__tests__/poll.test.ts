import { describe, expect, test, vi } from "vitest";
import { startPolling, type PollTimers } from "../queries/poll";

/** Timers that run when the test says so. */
function manualTimers() {
  const queue: { fn: () => void; ms: number; id: number }[] = [];
  let id = 0;
  const timers: PollTimers = {
    setTimeout: (fn, ms) => {
      queue.push({ fn, ms, id: ++id });
      return id;
    },
    clearTimeout: (h) => {
      const i = queue.findIndex((q) => q.id === h);
      if (i >= 0) queue.splice(i, 1);
    },
  };
  return { timers, queue, fire: async () => void queue.shift()?.fn() };
}
const settle = () => new Promise((r) => setTimeout(r, 0));

describe("startPolling", () => {
  test("asks at once, and again an interval after each answer", async () => {
    const m = manualTimers();
    const tick = vi.fn(async () => {});
    startPolling(tick, 2000, m.timers);
    await settle();
    expect(tick).toHaveBeenCalledTimes(1);
    expect(m.queue.map((q) => q.ms)).toEqual([2000]);
    await m.fire();
    await settle();
    expect(tick).toHaveBeenCalledTimes(2);
  });

  test("a slow answer never overlaps the next ask", async () => {
    const m = manualTimers();
    let release!: () => void;
    let running = 0;
    let peak = 0;
    startPolling(
      async () => {
        peak = Math.max(peak, ++running);
        await new Promise<void>((r) => (release = r));
        running--;
      },
      10,
      m.timers,
    );
    await settle();
    expect(m.queue).toHaveLength(0);
    release();
    await settle();
    expect(m.queue).toHaveLength(1);
    expect(peak).toBe(1);
  });

  test("a tick that fails does not stop the polling", async () => {
    const m = manualTimers();
    let n = 0;
    startPolling(async () => {
      if (n++ === 0) throw new Error("warehouse is starting");
    }, 10, m.timers);
    await settle();
    expect(m.queue).toHaveLength(1);
    await m.fire();
    await settle();
    expect(n).toBe(2);
  });

  test("stop aborts the tick in flight, schedules nothing more and clears the timer", async () => {
    const m = manualTimers();
    let signal!: AbortSignal;
    let release!: () => void;
    const stop = startPolling(
      async (s) => {
        signal = s;
        await new Promise<void>((r) => (release = r));
      },
      10,
      m.timers,
    );
    await settle();
    stop();
    expect(signal.aborted).toBe(true);
    release();
    await settle();
    expect(m.queue).toHaveLength(0);

    const m2 = manualTimers();
    const stop2 = startPolling(async () => {}, 10, m2.timers);
    await settle();
    expect(m2.queue).toHaveLength(1);
    stop2();
    expect(m2.queue).toHaveLength(0);
  });
});

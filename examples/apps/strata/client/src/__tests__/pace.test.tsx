// @vitest-environment jsdom
import { act } from "react";
import { createRoot, type Root } from "react-dom/client";
import { afterEach, beforeEach, describe, expect, test, vi } from "vitest";
import { clock } from "../shell/clock";
import { PresenterMenu } from "../shell/PresenterMenu";
import { paceStatus, paceWords } from "../shell/pace";
import { reportStep, useStepReport } from "../shell/stepReport";

(globalThis as unknown as { IS_REACT_ACT_ENVIRONMENT: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

describe("ahead and behind", () => {
  // 1275 s on the critical path, 900 s of it still to come: 375 s should be spent by the step in view.
  test("under the time the plan allows is ahead, over it is behind, on it is on pace", () => {
    expect(paceStatus(125, 1275, 900)).toEqual({ kind: "ahead", seconds: 250 });
    expect(paceStatus(500, 1275, 900)).toEqual({ kind: "behind", seconds: 125 });
    expect(paceStatus(375, 1275, 900)).toEqual({ kind: "on", seconds: 0 });
  });
  test("the words", () => {
    expect(paceWords(125, 1275, 900)).toBe("4:10 ahead");
    expect(paceWords(500, 1275, 900)).toBe("2:05 behind");
    expect(paceWords(375, 1275, 900)).toBe("on pace");
  });
  test("at the start nothing is planned yet, so any time used is behind", () => {
    expect(paceWords(0, 1275, 1275)).toBe("on pace");
    expect(paceWords(10, 1275, 1275)).toBe("0:10 behind");
  });
});

describe("the menu says it, with the clock", () => {
  let root: Root;
  let container: HTMLElement;
  beforeEach(() => {
    vi.useFakeTimers();
    clock.reset();
    container = document.createElement("div");
    document.body.appendChild(container);
    root = createRoot(container);
  });
  afterEach(() => {
    act(() => root.unmount());
    container.remove();
    vi.useRealTimers();
  });
  const api = { status: async () => ({}) as never, start: async () => ({}) as never, stop: async () => ({}) as never, step: async () => undefined, recordings: async () => ({ names: [], rehearsal: false }) };
  const mount = (left: number) =>
    act(() =>
      root.render(
        <PresenterMenu open onClose={() => undefined} recording={{ mode: "live", name: null }} onLive={() => undefined} onRecorded={() => undefined} onChoose={() => undefined} showTimer onTimer={() => undefined} skim={false} onSkim={() => undefined} pace={{ critical: 1275, full: 1470, left }} api={api} />,
      ),
    );
  const line = () => container.querySelector("[aria-label='Time'] [role=status]")!.textContent;

  test("125 s used with 375 s planned is 4:10 ahead; 500 s used is 2:05 behind", () => {
    mount(900);
    act(() => void vi.advanceTimersByTime(125_000));
    expect(line()).toBe("Used 2:05 · critical path left 15:00 · 4:10 ahead");
    act(() => void vi.advanceTimersByTime(375_000));
    expect(line()).toBe("Used 8:20 · critical path left 15:00 · 2:05 behind");
  });
});

describe("the step report", () => {
  test("live mode reports the step; recorded mode sends nothing", () => {
    const step = vi.fn(async () => undefined);
    reportStep(true, "raster", "ras-tiles", { step });
    expect(step).toHaveBeenCalledWith("raster", "ras-tiles");
    step.mockClear();
    reportStep(false, "raster", "ras-tiles", { step });
    expect(step).not.toHaveBeenCalled();
  });

  test("the hook reports on a step change in live mode, and never in recorded mode", () => {
    const root = createRoot(document.createElement("div"));
    const spy = vi.spyOn(globalThis, "fetch").mockResolvedValue(new Response(null, { status: 204 }));
    const Probe = ({ live, step }: { live: boolean; step: string }) => {
      useStepReport(live, "raster", step);
      return null;
    };
    act(() => root.render(<Probe live={false} step="a" />));
    act(() => root.render(<Probe live={false} step="b" />));
    expect(spy).not.toHaveBeenCalled();
    act(() => root.render(<Probe live step="b" />));
    act(() => root.render(<Probe live step="c" />));
    const bodies = spy.mock.calls.map((c) => [String(c[0]), JSON.parse(String((c[1] as RequestInit).body))]);
    expect(bodies).toEqual([["/api/rehearse/step", { act: "raster", step: "b" }], ["/api/rehearse/step", { act: "raster", step: "c" }]]);
    act(() => root.unmount());
    spy.mockRestore();
  });
});

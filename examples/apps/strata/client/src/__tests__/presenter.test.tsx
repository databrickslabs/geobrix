// @vitest-environment jsdom
import { act } from "react";
import { createRoot, type Root } from "react-dom/client";
import { afterEach, beforeEach, expect, test, vi } from "vitest";
import type { RehearseApi, RehearsalStatus } from "../api";
import { PresenterMenu, megabytes, rehearsalLine, rehearsalName } from "../shell/PresenterMenu";
import { Footer } from "../shell/Footer";
import type { Act } from "../shell/types";

(globalThis as unknown as { IS_REACT_ACT_ENVIRONMENT: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

const idle: RehearsalStatus = { enabled: true, root: "/r", recording: null, captured: 0, skipped: 0, failed: 0, bytes: 0, maxBytes: 50 * 1024 * 1024, full: false, error: null };
let container: HTMLElement;
let root: Root;
beforeEach(() => {
  container = document.createElement("div");
  document.body.appendChild(container);
  root = createRoot(container);
});
test("Skim is a switch in the menu, off by default, and it calls back", async () => {
  const onSkim = vi.fn();
  mount({ onSkim });
  await flush();
  const box = [...container.querySelectorAll("label")].find((l) => /Skim/.test(l.textContent ?? ""))!.querySelector("input") as HTMLInputElement;
  expect(box.checked).toBe(false);
  await act(async () => box.click());
  expect(onSkim).toHaveBeenCalled();
  mount({ skim: true });
  expect(([...container.querySelectorAll("label")].find((l) => /Skim/.test(l.textContent ?? ""))!.querySelector("input") as HTMLInputElement).checked).toBe(true);
});

test("the menu shows the critical path and the full run, and with the timer on how much of the critical path is left", async () => {
  mount({ pace: { critical: 1275, full: 1470, left: 1275 } });
  await flush();
  const text = () => container.querySelector("[aria-label='Time']")!.textContent ?? "";
  expect(text()).toMatch(/Critical path 21:15 · full run 24:30/);
  expect(text()).not.toMatch(/left/);
  mount({ pace: { critical: 1275, full: 1470, left: 900 }, showTimer: true });
  await flush();
  expect(text()).toMatch(/Used \d+:\d\d · critical path left 15:00/);
  expect(text()).toMatch(/ahead|behind/);
});

test("a menu with no pace has no time section", async () => {
  mount({});
  await flush();
  expect(container.querySelector("[aria-label='Time']")).toBeNull();
});

afterEach(() => {
  act(() => root.unmount());
  container.remove();
});
const flush = () => act(async () => { await new Promise((r) => setTimeout(r, 0)); });

function fakeApi(over: Partial<RehearseApi> = {}): RehearseApi {
  return { status: async () => idle, start: async () => ({ ...idle, recording: "x" }), stop: async () => idle, step: async () => undefined, recordings: async () => ({ names: ["a", "b"], rehearsal: true }), ...over };
}
function mount(props: Partial<Parameters<typeof PresenterMenu>[0]> = {}) {
  const p = { open: true, onClose: () => undefined, recording: { mode: "live" as const, name: null }, onLive: () => undefined, onRecorded: () => undefined, onChoose: () => undefined, showTimer: false, onTimer: () => undefined, skim: false, onSkim: () => undefined, api: fakeApi(), ...props };
  act(() => root.render(<PresenterMenu {...p} />));
}
const btn = (text: RegExp) => [...container.querySelectorAll("button")].find((b) => text.test(b.textContent ?? "")) as HTMLButtonElement;

test("a closed menu draws nothing", () => {
  mount({ open: false });
  expect(container.innerHTML).toBe("");
});

test("it offers the recordings the server has, and choosing one says which", async () => {
  const onChoose = vi.fn();
  mount({ onChoose, recording: { mode: "recorded", name: "a" } });
  await flush();
  const select = container.querySelector("select") as HTMLSelectElement;
  expect([...select.options].map((o) => o.value)).toEqual(["a", "b"]);
  expect(select.value).toBe("a");
  await act(async () => {
    select.value = "b";
    select.dispatchEvent(new Event("change", { bubbles: true }));
  });
  expect(onChoose).toHaveBeenCalledWith("b");
});

test("Start rehearsal sends the name in the box; Stop is for a rehearsal that runs", async () => {
  const start = vi.fn(async (_n: string, _r?: boolean) => ({ ...idle, recording: "rehearsal-x" }));
  const stop = vi.fn(async () => idle);
  let status = idle;
  mount({ api: fakeApi({ start: (n, r) => { status = { ...idle, recording: n }; return start(n, r) as never; }, stop, status: async () => status }) });
  await flush();
  expect(btn(/^Stop$/).disabled).toBe(true);
  const input = container.querySelector("input[type=text], input:not([type])") as HTMLInputElement;
  expect(input.value).toMatch(/^rehearsal-\d{8}-\d{4}$/);
  await act(async () => btn(/Start rehearsal/).click());
  await flush();
  expect(start).toHaveBeenCalledWith(input.value, undefined);
  expect(btn(/Start rehearsal/).disabled).toBe(true);
  expect(btn(/^Stop$/).disabled).toBe(false);
  await act(async () => btn(/^Stop$/).click());
  expect(stop).toHaveBeenCalledTimes(1);
});

test("an error from the server is shown as its own sentence", async () => {
  mount({ api: fakeApi({ start: async () => Promise.reject(new Error("the recording x exists: choose another name")) }) });
  await flush();
  await act(async () => btn(/Start rehearsal/).click());
  await flush();
  expect(container.textContent).toContain("the recording x exists: choose another name");
});

test("Escape closes it; the live switch and the timer call back", async () => {
  const onClose = vi.fn();
  const onTimer = vi.fn();
  const onRecorded = vi.fn();
  mount({ onClose, onTimer, onRecorded });
  await flush();
  await act(async () => btn(/^Live$/).click());
  expect(onRecorded).toHaveBeenCalled();
  await act(async () => (container.querySelector("input[type=checkbox]") as HTMLInputElement).click());
  expect(onTimer).toHaveBeenCalled();
  act(() => {
    container.querySelector("aside")!.dispatchEvent(new KeyboardEvent("keydown", { key: "Escape", bubbles: true }));
  });
  expect(onClose).toHaveBeenCalled();
});

test("with no place for recordings, Start is off and the line says why", async () => {
  mount({ api: fakeApi({ status: async () => ({ ...idle, enabled: false, reason: "no place for recordings: set STRATA_RECORDINGS_DIR" }), recordings: async () => ({ names: [], rehearsal: true }) }) });
  await flush();
  expect(btn(/Start rehearsal/).disabled).toBe(true);
  expect(container.textContent).toContain("set STRATA_RECORDINGS_DIR");
});

test("where the rehearsal is off, the menu still plays recordings but draws no rehearsal controls and never asks for its status", async () => {
  const status = vi.fn(async () => idle);
  mount({ api: fakeApi({ status, recordings: async () => ({ names: ["a"], rehearsal: false }) }), recording: { mode: "recorded", name: "a" } });
  await flush();
  expect(container.querySelector("select")).not.toBeNull();
  expect(container.querySelector('section[aria-label="Rehearsal"]')).toBeNull();
  expect(btn(/Start rehearsal/)).toBeUndefined();
  expect(status).not.toHaveBeenCalled();
});

test("the rehearsal line reports the count and size, a full recording and what was not kept", () => {
  expect(rehearsalLine({ ...idle, recording: "r", captured: 12, bytes: 2.5 * 1024 * 1024 })).toBe("Recording r: 12 responses, 2.5 MB of 50 MB.");
  expect(rehearsalLine({ ...idle, recording: "r", full: true })).toContain("full");
  expect(rehearsalLine({ ...idle, recording: "r", skipped: 3 })).toContain("3 not kept");
  expect(rehearsalLine(idle)).toBe("Not recording.");
  expect(megabytes(60 * 1024 * 1024)).toBe("60 MB");
});

test("a write the Volume refused shows as an error in the menu, not as a response left out", async () => {
  const refused = { ...idle, recording: "r", captured: 2, failed: 3, error: "Files API 403 for /Volumes/c/s/v/recordings/r/x.json" };
  expect(rehearsalLine(refused)).toBe("Recording r: 2 responses, 0.0 MB of 50 MB. 3 could not be written: Files API 403 for /Volumes/c/s/v/recordings/r/x.json");
  mount({ api: fakeApi({ status: async () => refused }) });
  await flush();
  expect(container.querySelector(".engine-error")?.textContent).toContain("could not be written");
  expect(container.querySelector('[role="alert"]')).not.toBeNull();
});

test("a rehearsal name carries the date and the minute", () => {
  expect(rehearsalName(new Date(2026, 11, 12, 9, 5))).toBe("rehearsal-20261212-0905");
});

const a: Act = { id: "a", title: "A", minutes: 1, steps: [{ id: "s", kind: "map", title: "s" }] };
function footer(live: boolean, recordingName: string | null) {
  act(() => root.render(<Footer acts={[a]} act={a} step={0} live={live} recordingName={recordingName} onLive={() => undefined} tileSource="volume" onTileSource={() => undefined} showTimer={false} onGoto={() => undefined} />));
}

test("the footer says recorded, and which recording, when the answers come from one", () => {
  footer(false, "rehearsal-dev");
  expect(container.querySelector(".badge-recorded")?.textContent).toBe("recorded · rehearsal-dev");
  footer(false, null);
  expect(container.querySelector(".badge-recorded")?.textContent).toBe("recorded");
  footer(true, "rehearsal-dev");
  expect(container.querySelector(".badge-recorded")).toBeNull();
});

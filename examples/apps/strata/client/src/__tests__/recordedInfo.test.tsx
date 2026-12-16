// @vitest-environment jsdom
// The footer's "recorded" label opens a popover about the recording: nothing about it is on the screen until it is asked for.
import { act } from "react";
import { createRoot, type Root } from "react-dom/client";
import { afterEach, beforeEach, expect, test, vi } from "vitest";
import { makeRecordingStore, recordedFetch, RECORDED_HEADER, type RecordingInfo } from "../recording";
import { Footer } from "../shell/Footer";
import { ALWAYS_LIVE, holdsWords, RecordedInfo, whenRecorded } from "../shell/RecordedInfo";
import type { Act } from "../shell/types";

(globalThis as unknown as { IS_REACT_ACT_ENVIRONMENT: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

let host: HTMLElement;
let root: Root;
beforeEach(() => {
  host = document.createElement("div");
  document.body.appendChild(host);
  root = createRoot(host);
});
afterEach(() => {
  act(() => root.unmount());
  host.remove();
});

const flush = () => act(async () => void (await Promise.resolve()));
const INFO: RecordingInfo = { name: "rehearsal-1", startedAt: "2026-12-12T09:05:00.000Z", steps: 14, calls: 70 };

async function mount(name: string | null, o: { info?: RecordingInfo | null; store?: ReturnType<typeof makeRecordingStore>; onLive?: () => void } = {}) {
  const store = o.store ?? makeRecordingStore({ mode: "recorded", name });
  const load = vi.fn(async () => (o.info === undefined ? INFO : o.info));
  act(() => root.render(<RecordedInfo name={name} onLive={o.onLive ?? (() => undefined)} store={store} load={load} />));
  return { store, load, button: host.querySelector("button.badge-recorded") as HTMLButtonElement };
}
const click = (el: Element) => act(() => void el.dispatchEvent(new MouseEvent("click", { bubbles: true })));
const popover = () => host.querySelector<HTMLElement>('[role="dialog"]');
const count = (k: string) => popover()!.querySelector(`[data-count="${k}"] dd`)!.textContent;

test("closed, the label is all there is: a button named for the recording, with a short tooltip", async () => {
  const { button, load } = await mount("rehearsal-1");
  expect(button.textContent).toBe("recorded · rehearsal-1");
  expect(button.getAttribute("data-tip")).toBe("Recorded mode: click for details");
  expect(button.getAttribute("aria-haspopup")).toBe("dialog");
  expect(button.getAttribute("aria-expanded")).toBe("false");
  expect(popover()).toBeNull();
  // nothing is asked of the server until the popover opens
  expect(load).not.toHaveBeenCalled();
});

test("open, it names the recording, says when it was made and what it holds, and what this session has had", async () => {
  const { button, store, load } = await mount("rehearsal-1");
  click(button);
  await flush();
  expect(load).toHaveBeenCalledWith("rehearsal-1");
  expect(button.getAttribute("aria-expanded")).toBe("true");
  const p = popover()!;
  expect(p.getAttribute("aria-label")).toBe("Recorded mode");
  expect(p.textContent).toContain("rehearsal-1");
  expect(p.querySelector('[data-field="when"]')!.textContent).toBe(`Recorded: ${whenRecorded(INFO.startedAt)}`);
  expect(p.querySelector('[data-field="when"]')!.textContent).toMatch(/2026/);
  expect(p.querySelector('[data-field="holds"]')!.textContent).toBe("Holds 14 steps, 70 calls");
  expect([count("played"), count("live"), count("refused")]).toEqual(["0", "0", "0"]);
  expect(p.textContent).toContain(ALWAYS_LIVE);
  expect(ALWAYS_LIVE).toBe("Map tiles from the Volume always load live; an engine tile the recording lacks comes from the Volume, marked.");
  expect(button.getAttribute("aria-controls")).toBe(p.id);
  // the counts follow the calls while it is open
  const answers = [{ h: "hit", s: 200 }, { h: "miss", s: 200 }, { h: "miss", s: 409 }];
  const f = recordedFetch((async () => {
    const a = answers.shift()!;
    return new Response("{}", { status: a.s, headers: { [RECORDED_HEADER]: a.h } });
  }) as typeof fetch, store);
  for (let i = 0; i < 3; i++) await act(async () => void (await f("/api/x")));
  expect([count("played"), count("live"), count("refused")]).toEqual(["1", "1", "1"]);
});

test("with no recording named it says the answers are the app's own, and still counts", async () => {
  const { button, load } = await mount(null);
  expect(button.textContent).toBe("recorded");
  click(button);
  await flush();
  expect(load).not.toHaveBeenCalled();
  const p = popover()!;
  expect(p.textContent).toContain("Answers come from the results built into the app.");
  expect(p.querySelector('[data-field="when"]')).toBeNull();
  expect(count("played")).toBe("0");
  expect(p.textContent).toContain(ALWAYS_LIVE);
});

test("a recording made before the date was kept says the date is unknown; one the server cannot read says so", async () => {
  const old = await mount("old", { info: { ...INFO, name: "old", startedAt: null, steps: 0, calls: 1 } });
  click(old.button);
  await flush();
  expect(popover()!.querySelector('[data-field="when"]')!.textContent).toBe("Recorded: date unknown");
  expect(popover()!.querySelector('[data-field="holds"]')!.textContent).toBe("Holds 1 call");
  act(() => root.unmount());
  root = createRoot(host);
  const gone = await mount("gone", { info: null });
  click(gone.button);
  await flush();
  expect(popover()!.textContent).toContain("The recording’s details could not be read.");
});

test("the date is the manifest's, in the viewer's zone; steps are left out when none was timed", () => {
  expect(whenRecorded("2026-12-12T09:05:00.000Z")).toBe(new Date("2026-12-12T09:05:00.000Z").toLocaleString(undefined, { dateStyle: "medium", timeStyle: "short" }));
  expect(whenRecorded(null)).toBe("date unknown");
  expect(whenRecorded("not a date")).toBe("date unknown");
  expect(holdsWords({ steps: 0, calls: 70 })).toBe("70 calls");
  expect(holdsWords({ steps: 1, calls: 2 })).toBe("1 step, 2 calls");
});

test("Escape closes it and the focus goes back to the label; so does a click outside", async () => {
  const { button } = await mount("rehearsal-1");
  click(button);
  await flush();
  const go = popover()!.querySelector<HTMLButtonElement>(".rec-pop-live")!;
  act(() => go.focus());
  act(() => void document.dispatchEvent(new KeyboardEvent("keydown", { key: "Escape", bubbles: true })));
  expect(popover()).toBeNull();
  expect(document.activeElement).toBe(button);
  click(button);
  await flush();
  act(() => void document.body.dispatchEvent(new MouseEvent("mousedown", { bubbles: true })));
  expect(popover()).toBeNull();
});

test("Go live does what R does", async () => {
  const onLive = vi.fn();
  const { button } = await mount("rehearsal-1", { onLive });
  click(button);
  await flush();
  click(popover()!.querySelector(".rec-pop-live")!);
  expect(onLive).toHaveBeenCalledTimes(1);
});

const a: Act = { id: "a", title: "A", minutes: 1, steps: [{ id: "s", kind: "map", title: "s" }] };
function footer(live: boolean) {
  act(() => root.render(<Footer acts={[a]} act={a} step={0} live={live} recordingName="r" onLive={() => undefined} tileSource="volume" onTileSource={() => undefined} showTimer={false} onGoto={() => undefined} />));
}

test("the switch says what each mode means on hover, and the label is there in recorded mode only", () => {
  footer(true);
  const sw = host.querySelector(".chip[role=switch]")!;
  expect(sw.getAttribute("data-tip")).toBe("Live: every answer comes from the workspace now. R switches to recorded");
  expect(sw.getAttribute("title")).toBeNull();
  expect(host.querySelector(".badge-recorded")).toBeNull();
  footer(false);
  expect(host.querySelector(".chip[role=switch]")!.getAttribute("data-tip")).toMatch(/R switches to live$/);
  expect(host.querySelector(".badge-recorded")).not.toBeNull();
});

test("Go live in the footer turns recorded mode off and puts the focus on the switch", async () => {
  const onLive = vi.fn();
  act(() => root.render(<Footer acts={[a]} act={a} step={0} live={false} recordingName="r" onLive={onLive} tileSource="volume" onTileSource={() => undefined} showTimer={false} onGoto={() => undefined} />));
  click(host.querySelector(".badge-recorded")!);
  await flush();
  click(host.querySelector(".rec-pop-live")!);
  expect(onLive).toHaveBeenCalled();
  expect(document.activeElement).toBe(host.querySelector(".chip[role=switch]"));
});

// @vitest-environment jsdom
// What a viewer reads names topics and steps by their names: no "Act", no "act", no "Step 3" or "step 3", in the shell, the copy or the act script.
// "step" as a plain word stays ("Build diagrams step by step", "This step").
import { readFileSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { act, type ReactNode } from "react";
import { createRoot } from "react-dom/client";
import { afterEach, beforeEach, expect, test, vi } from "vitest";
import { parse } from "yaml";
import type { RehearseApi } from "../api";
import { acts } from "../data";
import { DataChip } from "../scale/ScaleViews";
import { ActTabs } from "../shell/ActTabs";
import { CacheMenu } from "../shell/CacheMenu";
import { Footer } from "../shell/Footer";
import { announcement } from "../shell/format";
import { PresenterMenu } from "../shell/PresenterMenu";
import { ArchitectureStep, MapStep, PanelStep } from "../shell/Stage";
import { labelOf, type Step } from "../shell/types";

(globalThis as unknown as { IS_REACT_ACT_ENVIRONMENT: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

const APP = resolve(dirname(fileURLToPath(import.meta.url)), "../../..");
const UNIT = /\bAct\b|\bact\b|Step \d|step \d/;

/** Every string an element shows or says: its text, and the labels, titles and tooltips on it and in it. */
function words(root: Element): string[] {
  const out = [root.textContent ?? ""];
  for (const el of root.querySelectorAll("*")) for (const a of ["aria-label", "title", "data-tip", "placeholder"]) {
    const v = el.getAttribute(a);
    if (v) out.push(v);
  }
  return out;
}
const offending = (list: string[]) => list.filter((w) => UNIT.test(w));
const strings = (v: unknown): string[] => (typeof v === "string" ? [v] : Array.isArray(v) ? v.flatMap(strings) : v && typeof v === "object" ? Object.values(v).flatMap(strings) : []);

let host: HTMLElement;
beforeEach(() => {
  host = document.createElement("div");
  document.body.appendChild(host);
  vi.stubGlobal("fetch", vi.fn(async () => new Response(null, { status: 204 })));
});
afterEach(() => {
  vi.unstubAllGlobals();
  document.body.innerHTML = "";
});
function show(node: ReactNode) {
  const root = createRoot(host);
  act(() => root.render(node));
  return () => act(() => root.unmount());
}

test("the tabs, the header and the ⋯ menu: topic names, no numbers", () => {
  const done = show(<ActTabs acts={acts} active={acts[0].id} theme="dark" onToggleTheme={() => undefined} />);
  act(() => (document.querySelector(".cache-more") as HTMLElement).click());
  expect(offending(words(document.body))).toEqual([]);
  expect(document.querySelector("nav.tabs")?.getAttribute("aria-label")).toBe("Topics");
  expect([...document.querySelectorAll("nav.tabs a")].map((a) => a.textContent)).toEqual(acts.map((a) => a.title));
  done();
});

test("the footer of every step: its label, its place in the topic, its dots", () => {
  for (const a of acts)
    a.steps.forEach((_, i) => {
      const done = show(<Footer acts={acts} act={a} step={i} live onLive={() => undefined} tileSource="volume" onTileSource={() => undefined} showTimer onGoto={() => undefined} />);
      expect(offending(words(host)), `${a.id} ${i}`).toEqual([]);
      done();
    });
});

test("the heading of a step of each kind, and what a screen reader hears, for every step", () => {
  for (const a of acts)
    for (const s of a.steps) {
      expect(announcement(a.title, labelOf(s), s.title)).not.toMatch(UNIT);
      const stand = { id: `${s.id}-stand-in`, title: s.title, label: s.label } as Step;
      for (const node of [
        <ArchitectureStep key="a" act={a} step={{ ...stand, kind: "architecture", diagram: "none" }} reveal={0} />,
        <MapStep key="m" act={a} step={{ ...stand, kind: "map" }} reveal={0} />,
        <PanelStep key="p" act={a} step={{ ...stand, kind: "panel", panel: "none" }} reveal={0} overMap={false} />,
      ]) {
        const done = show(node);
        expect(offending(words(host)), s.id).toEqual([]);
        done();
      }
    }
});

test("the presenter menu", async () => {
  const idle = { enabled: true, root: "/r", recording: null, captured: 0, skipped: 0, failed: 0, bytes: 0, maxBytes: 1, full: false, error: null };
  const api: RehearseApi = { status: async () => idle, start: async () => idle, stop: async () => idle, step: async () => undefined, recordings: async () => ({ names: [], rehearsal: true }) };
  const done = show(<PresenterMenu open onClose={() => undefined} recording={{ mode: "live", name: null }} onLive={() => undefined} onRecorded={() => undefined} onChoose={() => undefined} showTimer onTimer={() => undefined} skim={false} onSkim={() => undefined} pace={{ critical: 100, full: 200, left: 50 }} api={api} />);
  await act(async () => {
    await new Promise((r) => setTimeout(r, 0));
  });
  expect(offending(words(host))).toEqual([]);
  done();
});

test("the Data in play chip and its panel say topic", () => {
  const done = show(<DataChip act="raster" />);
  act(() => (host.querySelector(".data-chip") as HTMLElement).click());
  expect(offending(words(host))).toEqual([]);
  expect(host.querySelector(".data-chip")?.getAttribute("data-tip")).toMatch(/What this topic reads/);
  done();
});

test("the copy and the act script: titles, labels and the drawer's cards", () => {
  const explainers = parse(readFileSync(resolve(APP, "content/explainers.yaml"), "utf8"));
  expect(offending(strings(explainers).filter((s) => !/^https?:\/\//.test(s)))).toEqual([]);
  const script = acts.flatMap((a) => [a.title, ...a.steps.flatMap((s) => [s.title, labelOf(s), ...(s.drawer ?? []).flatMap((d) => strings([d.headline, d.sentence, d.tab, d.facts]))])]);
  expect(offending(script)).toEqual([]);
});

test("the Tailor dialog over the real script", () => {
  const done = show(<CacheMenu tailor={{ acts, cut: { hidden: new Set(["ras-bands"]) }, onCut: () => undefined, presets: [{ name: "Short", hidden: [] }], onPresets: () => undefined }} />);
  act(() => (document.querySelector(".cache-more") as HTMLElement).click());
  act(() => ([...document.querySelectorAll(".cache-item")].find((b) => b.textContent === "Tailor the talk…") as HTMLElement).click());
  expect(document.querySelector('[role="dialog"]')).not.toBeNull();
  expect(offending(words(document.body))).toEqual([]);
  done();
});

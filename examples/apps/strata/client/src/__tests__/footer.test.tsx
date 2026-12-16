// @vitest-environment jsdom
import { readFileSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { act } from "react";
import { createRoot } from "react-dom/client";
import { expect, test } from "vitest";
import { Footer } from "../shell/Footer";
import type { Act } from "../shell/types";

(globalThis as unknown as { IS_REACT_ACT_ENVIRONMENT: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

const a: Act = { id: "a", title: "A", minutes: 1, steps: [{ id: "s", kind: "map", title: "s" }] };

function render(props: { tileFallback?: string | null; tileP50?: number | null; tileCached?: number; tileSource?: "volume" | "rt" }) {
  const el = document.createElement("div");
  const root = createRoot(el);
  const picked: string[] = [];
  act(() =>
    root.render(
      <Footer acts={[a]} act={a} step={0} live onLive={() => undefined} tileSource={props.tileSource ?? "volume"} onTileSource={(s) => picked.push(s)} showTimer={false} onGoto={() => undefined} {...props} />,
    ),
  );
  return { el, picked };
}

test("the footer shows the fallback badge when the route served the Volume instead", () => {
  const { el } = render({ tileSource: "rt", tileFallback: "timeout", tileP50: 1511 });
  expect(el.querySelector(".badge-fallback")?.textContent).toBe("served from Volume · timeout");
  expect(el.querySelector(".tile-lat")?.textContent).toMatch(/^p50 1\.51 s/);
});

test("the p50 says how many tiles came from a cache and are not in it, so nothing is hidden", () => {
  const { el } = render({ tileSource: "rt", tileP50: 9, tileCached: 40 });
  expect(el.querySelector(".tile-p50")?.textContent).toBe("p50 9.0 ms · 40 from cache");
  // with nothing but cached tiles there is no median to show, and the line says so
  const none = render({ tileSource: "rt", tileP50: null, tileCached: 12 });
  expect(none.el.querySelector(".tile-p50")?.textContent).toBe("no tiles read yet · 12 from cache");
  // and with none cached the words are as they were
  expect(render({ tileSource: "rt", tileP50: 9 }).el.querySelector(".tile-p50")?.textContent).toBe("p50 9.0 ms");
});

test("with no fallback and no tiles read yet it shows neither", () => {
  const { el } = render({});
  expect(el.querySelector(".badge-fallback")).toBeNull();
  expect(el.querySelector(".tile-lat")).toBeNull();
});

test("the select offers the four sources", () => {
  const { el } = render({});
  const tiles = [...el.querySelectorAll("label")].find((l) => /Tiles/.test(l.textContent ?? ""))!;
  expect([...tiles.querySelectorAll("option")].map((o) => o.value)).toEqual(["volume", "dbsql", "rt", "lakebase"]);
});

const built: Act = {
  id: "b",
  title: "B",
  minutes: 1,
  steps: [
    { id: "a1", kind: "architecture", title: "First", reveals: 3 },
    { id: "m1", kind: "map", title: "Map" },
    { id: "a2", kind: "architecture", title: "Second", reveals: 2 },
  ],
};

function renderBuilt(step: number, reveal: number, stepByStep = true) {
  const el = document.createElement("div");
  const root = createRoot(el);
  const went: [number, number | undefined][] = [];
  act(() =>
    root.render(
      <Footer acts={[built]} act={built} step={step} reveal={reveal} stepByStep={stepByStep} live onLive={() => undefined} tileSource="volume" onTileSource={() => undefined} showTimer={false} onGoto={(i, r) => went.push([i, r])} />,
    ),
  );
  return { el, went };
}

test("a step that builds in stages has smaller dots after its dot, before the next step's, and the pulse follows the stages left", () => {
  const { el } = renderBuilt(0, 1);
  const kids = [...el.querySelectorAll(".dots button")].map((b) => b.className.split(" ").slice(0, 1)[0]);
  expect(kids).toEqual(["dot", "minor", "minor", "dot", "dot", "minor"]);
  expect([...el.querySelectorAll(".minor")].map((m) => m.classList.contains("is-on"))).toEqual([true, false, false]);
  expect(el.querySelectorAll(".dot.is-building").length).toBe(1);
  expect(el.querySelector(".dot")?.classList.contains("is-building")).toBe(true);
});

test("fully built, or on another step, no dot pulses", () => {
  expect(renderBuilt(0, 2).el.querySelector(".is-building")).toBeNull();
  expect(renderBuilt(1, 0).el.querySelector(".is-building")).toBeNull();
});

test("the labels name the parts; the shown part is current; the dots are buttons, in tab order", () => {
  const { el } = renderBuilt(0, 1);
  const labels = [...el.querySelectorAll(".dots button")].map((b) => b.getAttribute("aria-label"));
  expect(labels).toEqual([
    "First (architecture), builds in 3 parts, 2 shown",
    "First, part 2 of 3",
    "First, part 3 of 3",
    "Map (map)",
    "Second (architecture), builds in 2 parts, 0 shown",
    "Second, part 2 of 2",
  ]);
  expect([...el.querySelectorAll(".minor")].map((m) => m.getAttribute("aria-current"))).toEqual(["true", null, null]);
  for (const b of el.querySelectorAll(".dots button")) {
    expect(b.getAttribute("tabindex")).toBeNull();
    expect(b.getAttribute("aria-hidden")).toBeNull();
  }
});

test("a major dot goes to its step; a minor dot goes to its step at its stage", () => {
  const { el, went } = renderBuilt(1, 0);
  const buttons = el.querySelectorAll<HTMLButtonElement>(".dots button");
  act(() => buttons[0].click());
  act(() => buttons[2].click());
  act(() => buttons[5].click());
  expect(went).toEqual([[0, undefined], [0, 2], [2, 1]]);
});

test("a skim step's dots, major and minor, carry the lighter style; the others do not", () => {
  const skimmed: Act = { ...built, steps: [built.steps[0], { ...built.steps[1], skim: true }, { ...built.steps[2], skim: true }] };
  const el = document.createElement("div");
  const root = createRoot(el);
  act(() => root.render(<Footer acts={[skimmed]} act={skimmed} step={0} live onLive={() => undefined} tileSource="volume" onTileSource={() => undefined} showTimer={false} onGoto={() => undefined} />));
  const groups = [...el.querySelectorAll(".dot-step")];
  expect(groups.map((g) => g.classList.contains("is-skim"))).toEqual([false, true, true]);
  expect(groups[2].querySelectorAll(".minor").length).toBe(1);
  // Still buttons in the path, still clickable.
  expect(groups[1].querySelector("button")?.getAttribute("aria-label")).toBe("Map (map, skim)");
});

test("the lighter style is a rule in the stylesheet that keeps the dots reachable", () => {
  const css = readFileSync(resolve(dirname(fileURLToPath(import.meta.url)), "../styles/shell.css"), "utf8");
  expect(css).toMatch(/\.dot-step\.is-skim \.dot, \.dot-step\.is-skim \.minor \{ opacity: \.5; \}/);
  expect(css).not.toMatch(/is-skim[^{]*\{[^}]*(pointer-events|display:\s*none|visibility)/);
});

test("the footer has a basemap select: gray, imagery, topo; a choice is passed on", () => {
  const el = document.createElement("div");
  const root = createRoot(el);
  const picked: string[] = [];
  act(() => root.render(<Footer acts={[a]} act={a} step={0} live onLive={() => undefined} tileSource="volume" onTileSource={() => undefined} basemap="imagery" onBasemap={(b) => picked.push(b)} showTimer={false} onGoto={() => undefined} />));
  const select = [...el.querySelectorAll("label")].find((l) => /Basemap/.test(l.textContent ?? ""))!.querySelector("select") as HTMLSelectElement;
  expect([...select.querySelectorAll("option")].map((o) => o.value)).toEqual(["gray", "imagery", "topo"]);
  expect([...select.querySelectorAll("option")].map((o) => o.textContent)).toEqual(["Gray", "Imagery", "Topo"]);
  expect(select.value).toBe("imagery");
  act(() => {
    select.value = "topo";
    select.dispatchEvent(new Event("change", { bubbles: true }));
  });
  expect(picked).toEqual(["topo"]);
});

test("the timer's budget is the critical path in minutes: skim steps are not in it", () => {
  const timed: Act = { id: "t", title: "T", steps: [{ id: "a", kind: "map", title: "a", seconds: 600 }, { id: "b", kind: "map", title: "b", seconds: 300, skim: true }, { id: "c", kind: "map", title: "c", seconds: 300 }] };
  const el = document.createElement("div");
  const root = createRoot(el);
  act(() => root.render(<Footer acts={[timed]} act={timed} step={0} live onLive={() => undefined} tileSource="volume" onTileSource={() => undefined} showTimer onGoto={() => undefined} />));
  expect(el.querySelector(".timer")?.textContent).toMatch(/of 15 min/);
});

test("built (not step by step), a step is one dot: no smaller dots, no pulse, no parts in the labels", () => {
  const { el, went } = renderBuilt(0, 2, false);
  expect(el.querySelectorAll(".minor").length).toBe(0);
  expect(el.querySelector(".is-building")).toBeNull();
  expect([...el.querySelectorAll(".dots button")].map((b) => b.getAttribute("aria-label"))).toEqual(["First (architecture)", "Map (map)", "Second (architecture)"]);
  act(() => void (el.querySelectorAll<HTMLElement>(".dot")[2].click()));
  expect(went).toEqual([[2, undefined]]);
});

test("the footer names the step by its label and its place in the topic; the group and the dots name the topic and the label", () => {
  const t: Act = { id: "raster", title: "Raster", steps: [{ id: "a", kind: "map", title: "Rasters as files", label: "File references" }, { id: "b", kind: "map", title: "Imagery and the lease", label: "Imagery & slope", skim: true }] };
  const el = document.createElement("div");
  act(() => createRoot(el).render(<Footer acts={[t]} act={t} step={1} live onLive={() => undefined} tileSource="volume" onTileSource={() => undefined} showTimer={false} onGoto={() => undefined} />));
  expect(el.querySelector(".foot-step")?.textContent).toBe("Imagery & slope · 2 of 2");
  expect(el.querySelector(".foot-step")?.getAttribute("data-tip")).toBe("Imagery and the lease\n2 of 2 in Raster");
  expect(el.querySelector('[role="group"]')?.getAttribute("aria-label")).toBe("Steps in Raster");
  const dots = [...el.querySelectorAll(".dots .dot")];
  expect(dots.map((d) => d.getAttribute("data-tip"))).toEqual(["File references\nRasters as files", "Imagery & slope\nImagery and the lease, quick"]);
  expect(dots.map((d) => d.getAttribute("aria-label"))).toEqual(["File references (map)", "Imagery & slope (map, skim)"]);
});

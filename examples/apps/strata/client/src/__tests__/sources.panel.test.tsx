// @vitest-environment jsdom
// The Sources step: a card for each dataset of the talk, grouped, each saying where it comes from and under what terms. Its words are content/sources.yaml.
import { readFileSync } from "node:fs";
import path from "node:path";
import { act } from "react";
import { createRoot, type Root } from "react-dom/client";
import { createRequire } from "node:module";
import { afterEach, beforeEach, describe, expect, test } from "vitest";
import { ShownCtx, StrataCtx } from "../context";
import { acts, datasetCards, explainers } from "../data";
import { EMPTY_FRAME } from "../map/liveGauges";
import { Registry } from "../panels/Registry";
import { Sources, tabAfter } from "../panels/Sources";
import { keyAction } from "../shell/useKeys";
import { cardForLayer, crsLabel } from "../shell/sourceCards";
import { resolveHash } from "../shell/hash";

// axe-core is a dependency of @axe-core/playwright (the e2e): load the copy beside it.
const axe = createRequire(createRequire(import.meta.url).resolve("@axe-core/playwright"))("axe-core") as { run(ctx: Element, opts: object): Promise<{ violations: { id: string; nodes: { target: unknown[] }[] }[] }> };

(globalThis as unknown as { IS_REACT_ACT_ENVIRONMENT: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

const registry = JSON.parse(readFileSync(path.resolve(__dirname, "../../../fixtures/queries/registry.json"), "utf8")) as Record<string, unknown>[];
const raw = readFileSync(path.resolve(__dirname, "../../../content/sources.yaml"), "utf8");
const keys = Object.keys(datasetCards.sources);

let root: Root;
let container: HTMLElement;
beforeEach(() => {
  container = document.createElement("div");
  document.body.appendChild(container);
  root = createRoot(container);
});
afterEach(() => {
  act(() => root.unmount());
  container.remove();
});

/** Choose each tab in turn and keep what its panel shows: the cards of the whole step, group by group. */
function walkTabs(container: HTMLElement): HTMLElement[] {
  const seen: HTMLElement[] = [];
  for (const tab of container.querySelectorAll<HTMLElement>('[role="tab"]')) {
    act(() => tab.click());
    seen.push(...container.querySelectorAll<HTMLElement>(".src-card"));
  }
  return seen;
}

describe("the Sources panel", () => {
  const mount = () => act(() => root.render(<Sources />));
  const tabs = () => [...container.querySelectorAll<HTMLElement>('[role="tab"]')];
  const key = (el: Element, k: string) => act(() => void el.dispatchEvent(new KeyboardEvent("keydown", { key: k, bubbles: true, cancelable: true })));

  test("the groups are tabs, named as the file names them, each with its count, and the first is chosen", () => {
    mount();
    expect(datasetCards.groups.map((g) => g.name)).toEqual(["Land & Ownership", "Wells & Infrastructure", "Imagery & Elevation", "Water", "From Space"]);
    expect(container.querySelector('[role="tablist"]')!.getAttribute("aria-label")).toBeTruthy();
    expect(tabs().map((t) => t.textContent)).toEqual(
      datasetCards.groups.map((g) => `${g.name}${Object.values(datasetCards.sources).filter((c) => c.group === g.id).length}`),
    );
    expect(tabs().map((t) => t.getAttribute("aria-selected"))).toEqual(["true", "false", "false", "false", "false"]);
    expect(tabs().map((t) => t.tabIndex)).toEqual([0, -1, -1, -1, -1]);
    const panel = container.querySelector('[role="tabpanel"]')!;
    expect(panel.getAttribute("aria-labelledby")).toBe(tabs()[0].id);
    expect(tabs()[0].getAttribute("aria-controls")).toBe(panel.id);
    expect(panel.getAttribute("data-group")).toBe("land");
  });

  test("the counts of the tabs add up to the sources, and a tab shows only its own group's cards", () => {
    mount();
    const counts = tabs().map((t) => Number(t.querySelector(".src-count")!.textContent));
    expect(counts.reduce((a, b) => a + b, 0)).toBe(keys.length);
    expect(container.querySelectorAll(".src-card")).toHaveLength(counts[0]);
    datasetCards.groups.forEach((g, i) => {
      act(() => tabs()[i].click());
      expect(tabs()[i].getAttribute("aria-selected")).toBe("true");
      expect(container.querySelectorAll('[role="tab"][aria-selected="true"]')).toHaveLength(1);
      expect([...container.querySelectorAll<HTMLElement>(".src-card")].map((c) => c.dataset.source)).toEqual(keys.filter((k) => datasetCards.sources[k].group === g.id));
      expect(container.querySelector('[role="tabpanel"]')!.getAttribute("aria-labelledby")).toBe(`src-tab-${g.id}`);
    });
  });

  test("the arrow keys move between the tabs and wrap, Home and End go to the ends, and the focus goes with the choice", () => {
    mount();
    document.body.focus();
    act(() => tabs()[0].focus());
    key(tabs()[0], "ArrowRight");
    expect(tabs()[1].getAttribute("aria-selected")).toBe("true");
    expect(document.activeElement).toBe(tabs()[1]);
    key(tabs()[1], "End");
    expect(document.activeElement).toBe(tabs()[4]);
    key(tabs()[4], "ArrowRight");
    expect(document.activeElement).toBe(tabs()[0]);
    key(tabs()[0], "ArrowLeft");
    expect(document.activeElement).toBe(tabs()[4]);
    key(tabs()[4], "Home");
    expect(document.activeElement).toBe(tabs()[0]);
    expect(tabs()[0].getAttribute("aria-selected")).toBe("true");
    expect(tabAfter("Enter", 2, 5)).toBeNull();
  });

  test("the page's arrow keys step the talk everywhere but on a tab, where they belong to the tabs", () => {
    mount();
    const tab = tabs()[0];
    expect(keyAction({ key: "ArrowRight", target: tab })).toBeNull();
    expect(keyAction({ key: "ArrowLeft", target: tab })).toBeNull();
    expect(keyAction({ key: "ArrowRight", target: document.body })).toBe("next");
    expect(keyAction({ key: "ArrowLeft", target: container.querySelector("a") })).toBe("prev");
    expect(keyAction({ key: "PageDown", target: tab })).toBe("next");
    expect(keyAction({ key: "e", target: tab })).toBe("explain");
  });

  test("every source has a card with its name, publisher, format and licence", () => {
    mount();
    const cards = walkTabs(container);
    expect(cards).toHaveLength(keys.length);
    for (const card of cards) {
      const k = card.dataset.source!;
      const c = datasetCards.sources[k];
      expect(card.querySelector(".src-name")!.textContent).toBe(c.name);
      expect(card.querySelector(".src-meta")!.textContent).toContain(c.publisher);
      expect(card.querySelector(".src-meta")!.textContent).toContain(c.via);
      expect(card.querySelector(".src-use")!.textContent).toBe(c.use);
      expect([...card.querySelectorAll(".src-chip")].map((x) => x.textContent)).toEqual([c.format, crsLabel(c.crs)]);
      expect(card.querySelector(".src-licence")!.textContent).toContain(c.licence);
    }
  });

  test("the publisher's page opens in a new tab, and says so", () => {
    mount();
    for (const card of walkTabs(container)) {
      const a = card.querySelector<HTMLAnchorElement>("a.src-ext")!;
      expect(a.getAttribute("href")).toBe(datasetCards.sources[card.dataset.source!].link);
      expect(a.target).toBe("_blank");
      expect(a.rel.split(" ")).toEqual(expect.arrayContaining(["noopener", "noreferrer"]));
      expect(a.getAttribute("aria-label")).toMatch(/opens in a new tab/);
    }
  });

  test("each step a card names is a link that opens that step, in another topic too", () => {
    mount();
    let n = 0;
    const topics = new Set<string>();
    for (const card of walkTabs(container)) {
      const k = card.dataset.source!;
      const links = [...card.querySelectorAll<HTMLAnchorElement>(".src-steps a")];
      const ids = links.map((a) => {
        const r = resolveHash(a.getAttribute("href")!, acts, acts)!;
        topics.add(r.act);
        return acts.find((x) => x.id === r.act)!.steps[r.step].id;
      });
      expect(ids, k).toEqual(datasetCards.sources[k].steps);
      n += links.length;
    }
    expect(n).toBeGreaterThan(keys.length);
    expect(topics.size).toBeGreaterThan(1);
  });

  test("a step the cut hides is not offered as a link", () => {
    const hidden = acts.map((a) => ({ ...a, steps: a.steps.filter((s) => s.id !== "ras-methane") }));
    mount();
    act(() => tabs()[4].click());
    expect(container.querySelector('.src-card[data-source="emit"] .src-steps a')).not.toBeNull();
    act(() => root.render(<ShownCtx.Provider value={hidden}><Sources /></ShownCtx.Provider>));
    expect(container.querySelector('.src-card[data-source="emit"] .src-steps a')).toBeNull();
  });

  test("a card has a tooltip with what it is used for and its terms, from the page's own tip layer", () => {
    mount();
    for (const card of walkTabs(container)) {
      const tip = card.getAttribute("data-tip")!;
      const c = datasetCards.sources[card.dataset.source!];
      expect(tip.split("\n")[0]).toBe(c.name);
      expect(tip).toContain(c.use);
      expect(tip).toContain(c.licence);
      expect(tip.split("\n").length).toBeLessThanOrEqual(4); // the tip layer shows a label and three values
    }
  });

  test("no workspace host, workspace id or token is in the cards or their file", () => {
    mount();
    walkTabs(container);
    const text = `${container.innerHTML}\n${raw}`;
    expect(text).not.toMatch(/databricks\.com\/\?o=|\.cloud\.databricks|azuredatabricks|adb-\d+|dbc-[0-9a-f]+|dapi[0-9a-f]{8}|\/Volumes\/|workspace[-_ ]?id/i);
    for (const c of Object.values(datasetCards.sources)) expect(new URL(c.link).hostname).not.toMatch(/databricks/);
  });

  test("axe finds nothing wrong with the tabs and the cards of any tab (the contrast, which needs a browser, is checked by the e2e)", async () => {
    mount();
    for (let i = 0; i < tabs().length; i++) {
      act(() => tabs()[i].click());
      const r = await axe.run(container, { rules: { "color-contrast": { enabled: false } } });
      expect(r.violations.map((v) => `${v.id}: ${v.nodes.map((n) => n.target.join(" ")).join(" | ")}`), `tab ${i}`).toEqual([]);
    }
  });
});

describe("the sources file", () => {
  test("every card has the fields the panel reads, and a group and steps that exist", () => {
    const steps = new Set(acts.flatMap((a) => a.steps.map((s) => s.id)));
    const groups = new Set(datasetCards.groups.map((g) => g.id));
    for (const [k, c] of Object.entries(datasetCards.sources)) {
      for (const f of ["name", "publisher", "via", "use", "format", "crs", "licence", "link", "group"] as const) expect(c[f], `${k}.${f}`).toBeTruthy();
      expect(groups.has(c.group), k).toBe(true);
      expect(c.steps.length, k).toBeGreaterThan(0);
      for (const s of c.steps) expect(steps.has(s), `${k} -> ${s}`).toBe(true);
    }
  });

  test("a CRS is read as people say it: a custom WKT by its name, a table as having none", () => {
    expect(crsLabel("EPSG:26913")).toBe("EPSG:26913");
    expect(crsLabel("WKT:AEA WGS84")).toBe("AEA WGS84");
    expect(crsLabel("none")).toBe("no CRS");
    expect(crsLabel("as served")).toBe("CRS as served");
  });

  test("the step's headline says how many sources there are, and its facts are counted from the file", () => {
    const e = explainers["reg-sources"];
    const words: Record<number, string> = { 25: "Twenty-five" };
    expect(e.headline).toContain(words[keys.length] ?? String(keys.length));
    const formats = new Set(Object.values(datasetCards.sources).map((c) => c.format));
    const publishers = new Set(Object.values(datasetCards.sources).map((c) => c.publisher));
    const facts = Object.fromEntries((e.hood!.facts as { v: string; l: string }[]).map((f) => [f.l, f.v]));
    expect(facts["sources"]).toBe(String(keys.length));
    expect(facts["file formats"]).toBe(String(formats.size));
    expect(facts["publishers"]).toBe(String(publishers.size));
    expect(JSON.stringify((e.hood as { flow?: unknown }).flow)).toContain(`${keys.length} `);
  });

  test("the step is the first of the registration topic, a quick panel the skim passes", () => {
    const reg = acts.find((a) => a.id === "registration")!;
    expect(reg.steps[0]).toMatchObject({ id: "reg-sources", kind: "panel", panel: "sources-panel", label: "Sources", skim: true, seconds: 30 });
  });
});

describe("the registry names its sources", () => {
  const mountRegistry = async () => {
    await act(async () => {
      root.render(
        <StrataCtx.Provider value={{ queries: { run: async () => ({ rows: registry, source: "live" as const }) }, guard: { requestId: 1 }, tileSource: "volume", gauges: { frame: EMPTY_FRAME, error: null, source: null } }}>
          <Registry />
        </StrataCtx.Provider>,
      );
      await new Promise((r) => setTimeout(r, 0));
    });
  };

  test("every layer the registry lists is the layer of one card, and no card claims a layer twice", () => {
    for (const r of registry) expect(cardForLayer(String(r.layer)), String(r.layer)).toBeDefined();
    const claimed = Object.values(datasetCards.sources).flatMap((c) => c.layers ?? []);
    expect(new Set(claimed).size).toBe(claimed.length);
    expect(cardForLayer("no_such_layer")).toBeUndefined();
  });

  test("each source cell has a tooltip with the plain name and the publisher", async () => {
    await mountRegistry();
    const cells = [...container.querySelectorAll<HTMLElement>("[data-layer]")];
    expect(cells.map((c) => c.dataset.layer).sort()).toEqual(registry.map((r) => String(r.layer)).sort());
    for (const el of cells) {
      const card = cardForLayer(el.dataset.layer!)!.card;
      const lines = el.getAttribute("data-tip")!.split("\n");
      expect(lines[0], el.dataset.layer).toBe(card.name);
      expect(lines[1]).toBe(card.publisher);
    }
  });
});

// @vitest-environment jsdom
import { act, type ReactNode } from "react";
import { createRoot, type Root } from "react-dom/client";
import { afterEach, beforeEach, describe, expect, test, vi } from "vitest";
import { Drawer } from "../shell/Drawer";
import { DiagramMarks } from "../shell/DiagramMarks";
import { HoodButton } from "../shell/HoodButton";
import { componentsOf, entriesFor, HoodCtx, HoodMark, makeHood } from "../shell/hood";
import { validateActs } from "../shell/content";
import type { Step } from "../shell/types";
import { sourceKey } from "../shell/sources";

(globalThis as unknown as { IS_REACT_ACT_ENVIRONMENT: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

const E = (file: string, start: string, extra: object = {}) => ({ file, start, lang: "python", ...extra });
/** An entry that carries a component's card. */
const C = (file: string, start: string, target: string, headline: string, extra: object = {}) =>
  E(file, start, { target, tab: headline.split(" ")[0], headline, sentence: `${headline} in one sentence.`, side: "geobrix", facts: [{ v: "1", l: "one" }, { v: "2", l: "two" }], icon: "file", docs: "https://docs.databricks.com/aws/en/volumes/", ...extra });
const step: Step = {
  id: "s",
  kind: "architecture",
  title: "A step",
  diagram: "d",
  drawer: [
    E("a.py", "def whole"),
    C("b.py", "def load", "load", "Load: the readers"),
    C("c.py", "def op", "operate", "Operate: the gbx_rst stage", { side: "databricks" }),
    E("d.py", "def op2", { target: "operate" }),
  ],
};

let root: Root;
let container: HTMLElement;
beforeEach(() => {
  container = document.createElement("div");
  document.body.appendChild(container);
  root = createRoot(container);
  HTMLDialogElement.prototype.showModal = function () {
    this.setAttribute("open", "");
  };
  HTMLDialogElement.prototype.close = function () {
    this.removeAttribute("open");
  };
});
afterEach(() => {
  act(() => root.unmount());
  container.remove();
});
const render = (ui: ReactNode) => act(() => root.render(ui));

describe("the components of a step", () => {
  test("are the targets of its drawer entries, once each, in the order the script names them, with their headline and tab", () => {
    expect(componentsOf(step).map((c) => [c.id, c.label, c.tab, c.card.side])).toEqual([
      ["load", "Load: the readers", "Load:", "geobrix"],
      ["operate", "Operate: the gbx_rst stage", "Operate:", "databricks"],
    ]);
    expect(componentsOf({ drawer: undefined })).toEqual([]);
    expect(componentsOf(undefined)).toEqual([]);
  });
  test("a target has its entries, and the step as a whole has the ones with none", () => {
    expect(entriesFor(step, "operate").map((d) => d.file)).toEqual(["c.py", "d.py"]);
    expect(entriesFor(step, "load").map((d) => d.file)).toEqual(["b.py"]);
    expect(entriesFor(step, null).map((d) => d.file)).toEqual(["a.py"]);
    expect(entriesFor(step, "nope")).toEqual([]);
  });
});

describe("the schema of a target", () => {
  const act = (drawer: object[]) => ({ acts: [{ id: "a", title: "A", steps: [{ id: "s", kind: "map", title: "S", label: "S", seconds: 60, view: { center: [0, 0], zoom: 5 }, drawer }] }] });
  const check = (drawer: object[]) => validateActs(act(drawer), { explainers: {}, fileExists: () => true }).join("\n");
  const base = { file: "f.py", start: "x", lang: "python" };
  const card = (extra: object = {}) => ({ ...base, target: "load", tab: "Load", headline: "Load the tiles", sentence: "Tiles are loaded in one pass.", side: "geobrix", facts: [{ v: "1", l: "tile" }, { v: "2", l: "tiles" }], ...extra });
  test("a target with a card is valid, later entries of it carry no card, and an entry with no target is the step's", () => {
    expect(check([card(), { ...base, target: "load" }, { ...base, start: "def whole" }])).toBe("");
    // The code of "This step" is never the code of a tab.
    expect(check([card(), { ...base, target: "load" }, base])).toMatch(/the code of "This step" .* is the code of a tab/);
  });
  test("a target needs a whole card", () => {
    expect(check([{ ...base, target: "load" }])).toMatch(/target load: needs a headline[\s\S]*needs a sentence[\s\S]*needs a tab[\s\S]*side must be[\s\S]*needs 2 to 4 facts/);
  });
  test("the old label is refused: it is the headline now", () => {
    expect(check([card(), { ...base, target: "load", label: "Load" }])).toMatch(/label is now its headline/);
  });
  test("a card with no target, and a second card on one target, are refused", () => {
    expect(check([{ ...base, headline: "Orphan" }])).toMatch(/no target/);
    expect(check([card(), card()])).toMatch(/only the first entry of the target "load" carries its card/);
  });
  test("a target is a plain id", () => {
    for (const t of ["Load", "a b", "", "x/y", 5]) expect(check([card({ target: t })]), String(t)).toMatch(/target is lower-case letters/);
    expect(check([card({ target: "slope_gt_10pct_acres" })])).toBe("");
  });
  test("the limits: 6 words in a headline, 20 in a sentence, 3 in a tab, 4 facts of 4 words, one sentence", () => {
    expect(check([card({ headline: "one two three four five six seven" })])).toMatch(/headline is 7 words, over the 6 allowed/);
    expect(check([card({ sentence: Array.from({ length: 21 }, (_, i) => `w${i}`).join(" ") + "." })])).toMatch(/sentence is 21 words, over the 20 allowed/);
    expect(check([card({ sentence: "One thing. Another thing." })])).toMatch(/more than one sentence/);
    expect(check([card({ tab: "a b c d" })])).toMatch(/tab is 4 words, over the 3 allowed/);
    expect(check([card({ facts: [{ v: "1", l: "one" }] })])).toMatch(/needs 2 to 4 facts/);
    expect(check([card({ facts: Array.from({ length: 5 }, () => ({ v: "1", l: "x" })) })])).toMatch(/needs 2 to 4 facts/);
    expect(check([card({ facts: [{ v: "1", l: "one" }, { v: "27", l: "COGs of the basin today" }] })])).toMatch(/fact 2 .* is over 4 words/);
    // A value of three words is over its own limit of two, though the whole fact is four words.
    expect(check([card({ facts: [{ v: "1", l: "one" }, { v: "a b c", l: "d" }] })])).toMatch(/fact 2 .* is over 4 words \(its value over 2\)/);
    expect(check([card({ facts: [{ v: "1", l: "one" }, { v: "27 big", l: "ok" }, { v: "", l: "x" }] })])).toMatch(/fact 3 needs a value \(v\) and a label \(l\)/);
  });
  test("the side is databricks or geobrix, the docs a public page, the icon a known picture", () => {
    expect(check([card({ side: "other" })])).toMatch(/side must be databricks or geobrix/);
    expect(check([card({ docs: "https://example.com/x" })])).toMatch(/docs must be a public/);
    expect(check([card({ icon: "rocket" })])).toMatch(/icon must be one of/);
  });
});

describe("the marker", () => {
  const open = vi.fn();
  const withHood = (ui: ReactNode) => <HoodCtx.Provider value={makeHood(step, open)}>{ui}</HoodCtx.Provider>;

  test("is there only where the step has an entry, is a real button and says what it opens", () => {
    render(withHood(<><HoodMark id="load" /><HoodMark id="operate" /><HoodMark id="nothing" /></>));
    const marks = [...container.querySelectorAll("button.hood-mark")];
    expect(marks.map((m) => m.getAttribute("aria-label"))).toEqual(["Under the hood: Load: the readers", "Under the hood: Operate: the gbx_rst stage"]);
    expect(marks.every((m) => m.tagName === "BUTTON" && m.getAttribute("type") === "button")).toBe(true);
    expect(container.querySelector("[data-target-of=nothing]")).toBeNull();
  });
  test("with no hood around it (a figure in a test, or a step with no entries) there is none", () => {
    render(<HoodMark id="load" />);
    expect(container.querySelector("button")).toBeNull();
  });
  test("a click opens the drawer at that component's entry", () => {
    open.mockClear();
    render(withHood(<HoodMark id="operate" />));
    act(() => container.querySelector<HTMLButtonElement>("button.hood-mark")!.click());
    expect(open).toHaveBeenCalledWith("operate");
  });
  test("a layer chip's marker stays positioned, so its drawn chip is the marker's size and does not cover the layer's name", async () => {
    const { readFileSync } = await import("node:fs");
    const css = readFileSync(`${process.cwd()}/client/src/styles/hub.css`, "utf8");
    expect(css).toMatch(/\.hood-mark\.is-chip \{[^}]*position: relative;/);
    expect(css).not.toMatch(/\.hood-mark\.is-chip \{[^}]*position: static/);
  });
  test("at rest a marker is faint but there, and a diagram's is full", async () => {
    const { readFileSync } = await import("node:fs");
    const css = readFileSync(`${process.cwd()}/client/src/styles/hub.css`, "utf8");
    expect(css).toMatch(/\.hood-mark \{[^}]*opacity: \.55;/);
    expect(css).toMatch(/\.hood-host:hover > \.hood-mark[^{]*\{ opacity: 1; \}/);
    expect(css).toMatch(/\.hood-layer \.hood-mark \{ opacity: 1;/);
  });
  test("the target is 24 px, the size of the hit area (the stylesheet says so)", async () => {
    const { readFileSync } = await import("node:fs");
    const css = readFileSync(`${process.cwd()}/client/src/styles/hub.css`, "utf8");
    expect(css).toMatch(/\.hood-mark \{[^}]*width: 24px; height: 24px;/);
    expect(css).toMatch(/\.hood-button \{[^}]*height: 24px;/);
    const sheet = readFileSync(`${process.cwd()}/client/src/styles/sheet.css`, "utf8");
    expect(sheet).toMatch(/\.hood-item \{[^}]*min-height: 28px;/);
  });
});

describe("the header button", () => {
  test("is there when the step has anything under the hood, opens the step as a whole, and is gone when it has nothing", () => {
    const open = vi.fn();
    render(<HoodCtx.Provider value={makeHood(step, open)}><HoodButton step={step} /></HoodCtx.Provider>);
    const b = container.querySelector<HTMLButtonElement>("button.hood-button")!;
    expect(b.textContent).toBe("Under the hood");
    act(() => b.click());
    expect(open).toHaveBeenCalledWith();
    const bare: Step = { id: "bare", kind: "map", title: "Bare" };
    render(<HoodCtx.Provider value={makeHood(bare, open)}><HoodButton step={bare} /></HoodCtx.Provider>);
    expect(container.querySelector("button")).toBeNull();
    render(<HoodCtx.Provider value={makeHood(bare, open)}><HoodButton step={bare} explainer={{ headline: "h", lead: "l", claims: [{ text: "t", source: "https://docs.databricks.com/x", reviewed: "2026-12-11" }] }} /></HoodCtx.Provider>);
    expect(container.querySelector("button.hood-button")).not.toBeNull();
  });
});

describe("the diagram's markers", () => {
  function Drawing() {
    return (
      <svg>
        <g className="node" data-target="load" />
        <g className="node gone"><g data-target="operate" /></g>
        <g className="node" data-target="no-entry" />
      </svg>
    );
  }
  const boxes: Record<string, DOMRect> = {};
  const rect = (l: number, t: number, w: number, h: number) => ({ left: l, top: t, right: l + w, bottom: t + h, width: w, height: h, x: l, y: t, toJSON: () => ({}) }) as DOMRect;

  beforeEach(() => {
    vi.spyOn(Element.prototype, "getBoundingClientRect").mockImplementation(function (this: Element) {
      const id = this.getAttribute("data-target");
      if (id && boxes[id]) return boxes[id];
      if (this.classList.contains("dg-body")) return rect(10, 20, 800, 400);
      return rect(0, 0, 0, 0);
    });
    boxes.load = rect(110, 120, 200, 80);
    boxes.operate = rect(400, 120, 200, 80);
    boxes["no-entry"] = rect(110, 220, 200, 80);
  });
  afterEach(() => vi.restoreAllMocks());

  test("a node with an entry that is on show has a marker at its top right corner, and no other node has", () => {
    const open = vi.fn();
    render(<HoodCtx.Provider value={makeHood(step, open)}><DiagramMarks reveal={0}><Drawing /></DiagramMarks></HoodCtx.Provider>);
    const marks = [...container.querySelectorAll<HTMLElement>(".hood-layer .hood-mark")];
    // The node with an entry that is not revealed yet (.gone) and the node with no entry get none.
    expect(marks.map((m) => m.getAttribute("data-target-of"))).toEqual(["load"]);
    expect(marks[0].style.left).toBe(`${310 - 10 - 12 - 2}px`);
    expect(marks[0].style.top).toBe(`${120 - 20 - 12}px`);
    expect(container.querySelector("[data-target=load]")?.getAttribute("data-hood")).toBe("1");
    expect(container.querySelector("[data-target=no-entry]")?.hasAttribute("data-hood")).toBe(false);
  });

  test("a row a laptop scales below the marker's height keeps its marker; a sliver does not get one", () => {
    // The serving schema's function rows are ~22 px high at 1280 wide; the marker is 24 px and must still show there.
    boxes.load = rect(110, 120, 200, 21);
    render(<HoodCtx.Provider value={makeHood(step, vi.fn())}><DiagramMarks reveal={0}><Drawing /></DiagramMarks></HoodCtx.Provider>);
    expect([...container.querySelectorAll(".hood-layer .hood-mark")].map((m) => m.getAttribute("data-target-of"))).toEqual(["load"]);
    boxes.load = rect(110, 120, 200, 17);
    render(<HoodCtx.Provider value={makeHood(step, vi.fn())}><DiagramMarks reveal={0}><Drawing /></DiagramMarks></HoodCtx.Provider>);
    expect(container.querySelectorAll(".hood-layer .hood-mark")).toHaveLength(0);
  });

  test("a click on a node opens its entry; a click on a node with no entry does nothing", () => {
    const open = vi.fn();
    render(<HoodCtx.Provider value={makeHood(step, open)}><DiagramMarks reveal={0}><Drawing /></DiagramMarks></HoodCtx.Provider>);
    act(() => container.querySelector<SVGGElement>("[data-target=load]")!.dispatchEvent(new MouseEvent("click", { bubbles: true })));
    expect(open).toHaveBeenCalledWith("load");
    open.mockClear();
    act(() => container.querySelector<SVGGElement>("[data-target=no-entry]")!.dispatchEvent(new MouseEvent("click", { bubbles: true })));
    expect(open).not.toHaveBeenCalled();
  });
});

describe("the drawer", () => {
  const hood = { headline: "The step in short", sentence: "What this step shows, in one sentence.", side: "databricks" as const, facts: [{ v: "7", l: "things" }, { v: "9 s", l: "to wait" }], docs: "https://docs.databricks.com/aws/en/delta/", icon: "layers" };
  const explainer = { headline: "H", lead: "L", hood };
  const sources = Object.fromEntries((step.drawer ?? []).map((d) => [sourceKey(d), { file: d.file, lang: d.lang, code: `code of ${d.file}` }]));
  const drawer = (target: string | null, st: Step = step, src: Record<string, never> | typeof sources = sources) => (
    <Drawer open onClose={() => undefined} step={st} explainer={explainer} sources={src as never} target={target} />
  );
  const items = () => [...container.querySelectorAll<HTMLElement>(".hood-item")];
  const code = () => [...container.querySelectorAll("pre code")].map((c) => c.textContent);
  const text = (sel: string) => container.querySelector(sel)?.textContent;

  test("lists the step and each component by its tab, and opens at the step with the step's own card", () => {
    render(drawer(null));
    expect(items().map((i) => i.textContent)).toEqual(["This step", "Load:", "Operate:"]);
    expect(items()[0].getAttribute("aria-current")).toBe("true");
    expect(text(".hood-entry-title")).toBe("The step in short");
    expect(code()).toEqual(["code of a.py"]);
  });

  test("a card has the same shape every time: side, headline, sentence, facts, code, a source link and a docs link", () => {
    render(drawer(null));
    expect(text(".side-badge")).toBe("Databricks");
    expect(container.querySelector(".hood-sheet")?.getAttribute("data-side")).toBe("databricks");
    expect(text(".sheet-sentence")).toBe("What this step shows, in one sentence.");
    expect([...container.querySelectorAll(".fact")].map((f) => [f.querySelector("b")?.textContent, f.querySelector("span")?.textContent])).toEqual([["7", "things"], ["9 s", "to wait"]]);
    const links = [...container.querySelectorAll<HTMLAnchorElement>("a")].map((a) => [a.textContent, a.getAttribute("href")]);
    expect(links).toEqual([["Source a.py", "https://github.com/databrickslabs/geobrix/blob/main/a.py"], ["Docs", "https://docs.databricks.com/aws/en/delta/"]]);
    expect(container.querySelector(".sheet-icon svg")).not.toBeNull();
    // No bullet lists: the facts are tiles, and nothing else is a list but the tabs.
    expect(container.querySelectorAll("ul li:not(.fact)").length).toBe(3);
  });

  test("a component has its own side and card; GeoBrix and Databricks are told apart", () => {
    render(drawer("load"));
    expect(text(".side-badge")).toBe("GeoBrix");
    expect(container.querySelector(".hood-sheet")?.getAttribute("data-side")).toBe("geobrix");
    expect(text(".hood-entry-title")).toBe("Load: the readers");
    render(drawer("operate"));
    expect(text(".side-badge")).toBe("Databricks");
  });

  test("a card with several files shows one at a time, with a switch between them", () => {
    render(drawer("operate"));
    const tabs = () => [...container.querySelectorAll<HTMLElement>(".code-tab")];
    expect(tabs().map((t) => [t.textContent, t.getAttribute("aria-pressed")])).toEqual([["c.py", "true"], ["d.py", "false"]]);
    expect(code()).toEqual(["code of c.py"]);
    act(() => tabs()[1].click());
    expect(code()).toEqual(["code of d.py"]);
    expect(tabs()[1].getAttribute("aria-pressed")).toBe("true");
    // Another card starts at its first file again, and a card with one file has no switch.
    act(() => items()[1].click());
    expect(container.querySelector(".code-switch")).toBeNull();
    act(() => items()[2].click());
    expect(code()).toEqual(["code of c.py"]);
  });

  test("opens at a component's entries, and focuses its headline", () => {
    render(drawer("operate"));
    expect(code()).toEqual(["code of c.py"]);
    expect(items()[2].getAttribute("aria-current")).toBe("true");
    const h = container.querySelector<HTMLElement>(".hood-entry-title")!;
    expect(h.textContent).toBe("Operate: the gbx_rst stage");
    expect(document.activeElement).toBe(h);
  });

  test("a click on another component in the list moves to its card", () => {
    render(drawer("operate"));
    act(() => items()[1].click());
    expect(code()).toEqual(["code of b.py"]);
    expect(text(".hood-entry-title")).toBe("Load: the readers");
    act(() => items()[0].click());
    expect(code()).toEqual(["code of a.py"]);
    expect(text(".hood-entry-title")).toBe("The step in short");
  });

  test("a target the step has no entry for opens the step as a whole", () => {
    render(drawer("gone"));
    expect(code()).toEqual(["code of a.py"]);
  });

  test("the overview tab carries its own class, apart from the tabs of the components; it shows why, the step end to end and the functions", () => {
    const withMore = { ...explainer, hood: { ...hood, why: "Why it is useful, in one sentence.", flow: { in: "1 thing goes in.", runs: "A function runs.", stored: "2 rows are kept.", reaches: "The map reads them." } } };
    const chips = { gbx_rst_slope: { name: "gbx_rst_slope", side: "geobrix", href: "https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_slope" }, st_area: { name: "st_area", side: "databricks", href: "https://docs.databricks.com/aws/en/sql/language-manual/sql-ref-st-geospatial-functions" } };
    const st: Step = { ...step, functions: ["gbx_rst_slope", "st_area"] };
    render(<Drawer open onClose={() => undefined} step={st} explainer={withMore} sources={sources as never} chips={chips as never} target={null} />);
    const [overview, ...tabs] = items();
    expect(overview.textContent).toBe("This step");
    expect(overview.classList.contains("hood-overview")).toBe(true);
    for (const t of tabs) expect(t.classList.contains("hood-overview")).toBe(false);
    expect(text(".sheet-why")).toContain("Why it is useful");
    expect([...container.querySelectorAll(".sheet-flow dt")].map((e) => e.textContent)).toEqual(["Goes in", "Runs", "Stored", "Reaches the map"]);
    const fns = [...container.querySelectorAll<HTMLAnchorElement>(".fn-chip")];
    expect(fns.map((a) => [a.textContent, a.dataset.side, a.getAttribute("href")?.startsWith("https://")])).toEqual([["gbx_rst_slope", "geobrix", true], ["st_area", "databricks", true]]);
  });

  test("a step with components and no step-level code says to pick one", () => {
    const only: Step = { ...step, drawer: step.drawer!.slice(1) };
    render(drawer(null, only));
    expect(container.textContent).toContain("The code is in the tabs");
    expect([...container.querySelectorAll(".hint-link")].map((b) => b.textContent)).toEqual(["Load:", "Operate:"]);
  });

  test("code is shown highlighted when the build highlighted it, and plain when it did not", () => {
    const key = sourceKey(step.drawer![0]);
    render(drawer(null, step, { [key]: { file: "a.py", lang: "python", code: "def x(): pass", html: '<span class="hljs-keyword">def</span> x(): pass' } } as never));
    expect(container.querySelector("pre code .hljs-keyword")?.textContent).toBe("def");
    render(drawer(null, step, { [key]: { file: "a.py", lang: "python", code: "<b>not html</b>" } } as never));
    expect(container.querySelector("pre code")?.textContent).toBe("<b>not html</b>");
    expect(container.querySelector("pre code b")).toBeNull();
  });

  test("a SQL snippet shown as deployed says where its names come from, once", () => {
    const withSql: Step = { ...step, drawer: [step.drawer![1], { ...step.drawer![1], target: "load" }] };
    const key = sourceKey(withSql.drawer![0]);
    render(drawer("load", withSql, { [key]: { file: "b.py", lang: "sql", code: "select 1", rendered: true } } as never));
    expect(container.querySelectorAll(".hood-note")).toHaveLength(1);
    expect(text(".hood-note")).toMatch(/Shown as deployed.*strata.*strata_gbx.*bundle variables/);
    render(drawer("load", withSql, { [key]: { file: "b.py", lang: "sql", code: "select 1" } } as never));
    expect(container.querySelector(".hood-note")).toBeNull();
  });

  test("a step with no components has no list", () => {
    const plain: Step = { ...step, drawer: [step.drawer![0]] };
    render(drawer(null, plain));
    expect(container.querySelector(".hood-list")).toBeNull();
    expect(code()).toEqual(["code of a.py"]);
  });
});

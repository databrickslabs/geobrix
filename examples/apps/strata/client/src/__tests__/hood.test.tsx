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
const step: Step = {
  id: "s",
  kind: "architecture",
  title: "A step",
  diagram: "d",
  drawer: [
    E("a.py", "def whole"),
    E("b.py", "def load", { target: "load", label: "Load: the readers" }),
    E("c.py", "def op", { target: "operate", label: "Operate: the gbx_rst stage" }),
    E("d.py", "def op2", { target: "operate", label: "Operate: the gbx_rst stage" }),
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
  test("are the targets of its drawer entries, once each, in the order the script names them, with their labels", () => {
    expect(componentsOf(step)).toEqual([
      { id: "load", label: "Load: the readers" },
      { id: "operate", label: "Operate: the gbx_rst stage" },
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
  const act = (drawer: object[]) => ({ acts: [{ id: "a", title: "A", steps: [{ id: "s", kind: "map", title: "S", seconds: 60, view: { center: [0, 0], zoom: 5 }, drawer }] }] });
  const check = (drawer: object[]) => validateActs(act(drawer), { explainers: {}, fileExists: () => true }).join("\n");
  const base = { file: "f.py", start: "x", lang: "python" };
  test("a target with a label is valid, and an entry with neither is the step's", () => {
    expect(check([{ ...base, target: "load", label: "Load" }, { ...base, target: "load", label: "Load" }, base])).toBe("");
  });
  test("a target needs a label", () => {
    expect(check([{ ...base, target: "load" }])).toMatch(/target "load" needs a label/);
    expect(check([{ ...base, target: "load", label: "  " }])).toMatch(/needs a label/);
  });
  test("a label needs a target", () => {
    expect(check([{ ...base, label: "Load" }])).toMatch(/a label needs a target/);
  });
  test("a target is a plain id", () => {
    for (const t of ["Load", "a b", "", "x/y", 5]) expect(check([{ ...base, target: t, label: "L" }]), String(t)).toMatch(/target is lower-case letters/);
    expect(check([{ ...base, target: "slope_gt_10pct_acres", label: "L" }])).toBe("");
  });
  test("the entries of a target agree on its label", () => {
    expect(check([{ ...base, target: "t", label: "One" }, { ...base, target: "t", label: "Two" }])).toMatch(/has two labels/);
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
    expect(css).toMatch(/\.hood-item \{[^}]*min-height: 24px;/);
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
  const sources = Object.fromEntries(
    (step.drawer ?? []).map((d) => [sourceKey(d), { file: d.file, lang: d.lang, code: `code of ${d.file}` }]),
  );
  const drawer = (target: string | null, open = true) => (
    <Drawer open={open} onClose={() => undefined} step={step} sources={sources} target={target} />
  );
  const items = () => [...container.querySelectorAll<HTMLElement>(".hood-item")];
  const code = () => [...container.querySelectorAll("pre code")].map((c) => c.textContent);

  test("lists the step and each component, and opens at the step as a whole with no target", () => {
    render(drawer(null));
    expect(items().map((i) => i.textContent)).toEqual(["This step", "Load: the readers", "Operate: the gbx_rst stage"]);
    expect(items()[0].getAttribute("aria-current")).toBe("true");
    expect(code()).toEqual(["code of a.py"]);
  });

  test("opens at a component's entries, and focuses its heading", () => {
    render(drawer("operate"));
    expect(code()).toEqual(["code of c.py", "code of d.py"]);
    expect(items()[2].getAttribute("aria-current")).toBe("true");
    const h = container.querySelector<HTMLElement>(".hood-entry-title")!;
    expect(h.textContent).toBe("Operate: the gbx_rst stage");
    expect(document.activeElement).toBe(h);
  });

  test("a click on another component in the list moves to its entry", () => {
    render(drawer("operate"));
    act(() => items()[1].click());
    expect(code()).toEqual(["code of b.py"]);
    act(() => items()[0].click());
    expect(code()).toEqual(["code of a.py"]);
  });

  test("a target the step has no entry for opens the step as a whole", () => {
    render(drawer("gone"));
    expect(code()).toEqual(["code of a.py"]);
  });

  test("a step with components and no step-level entry says to pick one", () => {
    const only: Step = { ...step, drawer: step.drawer!.slice(1) };
    render(<Drawer open onClose={() => undefined} step={only} sources={sources} target={null} />);
    expect(container.textContent).toContain("pick one above");
  });

  test("a SQL snippet shown as deployed says where its names come from", () => {
    const withSql: Step = { ...step, drawer: [{ ...step.drawer![1], lang: "sql" }] };
    const key = sourceKey(withSql.drawer![0]);
    render(<Drawer open onClose={() => undefined} step={withSql} sources={{ [key]: { file: "b.py", lang: "sql", code: "select 1", rendered: true } }} target="load" />);
    expect(container.querySelector(".hood-note")?.textContent).toMatch(/Shown as deployed.*strata.*strata_gbx.*bundle variables/);
    render(<Drawer open onClose={() => undefined} step={withSql} sources={{ [key]: { file: "b.py", lang: "sql", code: "select 1" } }} target="load" />);
    expect(container.querySelector(".hood-note")).toBeNull();
    // Two entries of one component: one note.
    const two: Step = { ...step, drawer: [step.drawer![2], step.drawer![3]] };
    const both = Object.fromEntries(two.drawer!.map((d) => [sourceKey(d), { file: d.file, lang: "sql", code: "select 1", rendered: true }]));
    render(<Drawer open onClose={() => undefined} step={two} sources={both} target="operate" />);
    expect(container.querySelectorAll(".hood-note")).toHaveLength(1);
  });

  test("a step with no components has no list, as before", () => {
    const plain: Step = { ...step, drawer: [step.drawer![0]] };
    render(<Drawer open onClose={() => undefined} step={plain} sources={sources} target={null} />);
    expect(container.querySelector(".hood-list")).toBeNull();
    expect(code()).toEqual(["code of a.py"]);
  });
});

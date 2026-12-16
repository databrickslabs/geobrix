// @vitest-environment jsdom
// The "Agents and tools" step states numbers about GeoBrix and about Strata's Genie space. None is typed in the drawing: they are counted from the
// manifest and from the space definition when the app is built, and what the drawing and the cards say is held to the sources here (the counts
// below are made a second way, so a wrong rule in the build shows).
import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { readFileSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, test } from "vitest";
import { acts, explainers } from "../data";
import { AgentWiring, BREADTH, COMMENTS } from "../diagrams/AgentWiring";
import { diagrams } from "../registry";

const REPO = resolve(dirname(fileURLToPath(import.meta.url)), "../../../../../..");
const manifest = JSON.parse(readFileSync(resolve(REPO, "python/geobrix/src/databricks/labs/gbx/manifest/functions.json"), "utf8")) as { functions: { sql_name: string; levels: { L4?: { stub?: string } } }[] };
const space = readFileSync(resolve(REPO, "examples/notebooks/strata/lakeflow/genie/_space.py"), "utf8");

/** The names in a top-level list of the space file, read line by line. */
function names(list: string): string[] {
  const line = space.split("\n").find((l) => l.startsWith(`${list} = [`))!;
  return line.slice(line.indexOf("[") + 1, line.lastIndexOf("]")).split(",").map((n) => n.trim().replace(/"/g, "")).filter(Boolean);
}

const step = acts.flatMap((a) => a.steps).find((s) => s.id === "agent-wiring")!;
const draw = (reveal: number) => {
  const host = document.createElement("div");
  host.innerHTML = renderToStaticMarkup(createElement(AgentWiring, { reveal, reveals: 3 }));
  return host;
};
const said = (host: Element) => [...host.querySelectorAll("text")].filter((t) => !t.closest(".gone")).map((t) => (t.textContent ?? "").replace(/\s+/g, " ").trim());

describe("the numbers are counted, not typed", () => {
  const installed = manifest.functions.filter((f) => f.levels.L4 && !f.levels.L4.stub);

  test("the build counts the GeoBrix functions that install as UC functions, and the raster ones", () => {
    expect(BREADTH.uc_functions).toBe(installed.length);
    expect(BREADTH.uc_raster).toBe(installed.filter((f) => /^gbx_rst_/.test(f.sql_name)).length);
    expect(BREADTH.uc_functions).toBeGreaterThan(BREADTH.uc_raster);
    expect(BREADTH.uc_raster).toBeGreaterThan(0);
  });

  test("the build counts the functions of Strata's Genie space: its own, and the GeoBrix ones attached to it", () => {
    expect(BREADTH.strata_functions).toBe(names("FUNCTIONS").length);
    expect(BREADTH.gbx_attached).toBe(names("GBX_FUNCTIONS").length);
    expect(names("GBX_FUNCTIONS").every((f) => /^gbx_rst_/.test(f) && installed.some((i) => i.sql_name === f))).toBe(true);
  });

  test("the drawing says them, in the sentence about the breadth and on the Unity Catalog node", () => {
    const words = said(draw(2));
    expect(words).toContain(`${BREADTH.uc_functions} GeoBrix functions install as UC functions, ${BREADTH.uc_raster} of them raster, and your own UC functions register beside them`);
    expect(words).toContain(`${BREADTH.strata_functions} Strata functions attached, calling ${BREADTH.gbx_attached} GeoBrix`);
    expect(words).toContain(`typed tables · ${COMMENTS} column comments`);
  });

  test("the step's card states the same numbers, and the Genie step's card states the functions attached", () => {
    const facts = Object.fromEntries(explainers["agent-wiring"].hood!.facts.map((f) => [f.l, f.v]));
    expect(facts).toEqual({
      "GeoBrix UC functions": String(BREADTH.uc_functions),
      "of them raster": String(BREADTH.uc_raster),
      "Strata functions": String(BREADTH.strata_functions),
      "column comments": String(COMMENTS),
    });
    expect(explainers["agent-genie"].hood!.facts.find((f) => f.l === "functions attached")!.v).toBe(String(BREADTH.strata_functions));
    expect(explainers["agent-genie"].hood!.facts.find((f) => f.l === "comments set")!.v).toBe(String(COMMENTS));
    expect((explainers["agent-genie"].hood as unknown as { flow: { in: string } }).flow.in).toContain(`${BREADTH.strata_functions} attached functions`);
  });
});

describe("the drawing", () => {
  test("is the diagram the step names, the last of the Agent topic, with three parts", () => {
    expect(diagrams[step.diagram!]).toBe(AgentWiring);
    expect(step).toMatchObject({ kind: "architecture", label: "Agents and tools", title: "Wire in any agent", seconds: 70, reveals: 3 });
    expect(acts.find((a) => a.id === "agent")!.steps.at(-1)!.id).toBe("agent-wiring");
  });

  test("draws what runs here first and what is only available later: the dotted parts come at the last part", () => {
    const first = said(draw(0)).join("|");
    expect(first).toContain("Agent panel");
    // the answer as a map is built in Strata, so it is drawn with the solid parts of the first stage: the Agent panel line says it, and the first stage holds no dotted card
    expect(first).toContain("the app: ask, read the answer, its SQL and its map");
    expect(first).toContain("SQL warehouse");
    expect(first).not.toContain("UNITY GATEWAY");
    expect(first).not.toContain("GeoBrix functions install");
    const last = said(draw(2)).join("|");
    for (const w of ["UNITY GATEWAY", "Managed MCP servers", "Custom MCP server", "Your own agent", "External MCP servers", "Unity Gateway models", "checked available"]) expect(last).toContain(w);
  });

  test("the answer as a map is a solid part, built in Strata; only the custom MCP server's map tools stay dotted", () => {
    const first = draw(0);
    const panel = [...first.querySelectorAll("g.reveal.r1 g.node")].find((g) => g.textContent?.includes("Agent panel"))!;
    expect(panel.textContent).toContain("its map");
    expect(panel.querySelector("rect.box")!.getAttribute("stroke-dasharray")).toBeNull();
    const custom = [...draw(2).querySelectorAll("g.node")].find((g) => g.getAttribute("data-target") === "mcp-custom")!;
    expect(custom.textContent).toContain("Strata routes as map tools");
    expect(custom.querySelector("rect.box")!.getAttribute("stroke-dasharray")).toBeTruthy();
    expect(draw(2).querySelector("desc")!.textContent).toContain("draws the places of the answer as a layer on the map");
  });

  test("every dotted item and the two solid nodes with code have a card in the drawer, and the drawing's targets are those cards", () => {
    const targets = [...draw(2).querySelectorAll("[data-target]")].map((e) => e.getAttribute("data-target")).sort();
    expect(targets).toEqual((step.drawer ?? []).map((d) => d.target!).sort());
    expect(targets).toHaveLength(7);
  });

  test("states no release status: the docs pages say none, so none is drawn or carded", () => {
    const all = [...said(draw(2)), ...(step.drawer ?? []).flatMap((d) => [d.headline, d.sentence, ...(d.facts ?? []).map((f) => `${f.v} ${f.l}`)]), ...Object.values(explainers["agent-wiring"].hood!.facts).flatMap((f) => [String(f)])].join(" ");
    expect(all).not.toMatch(/preview|beta|\bGA\b|generally available/i);
  });

  test("its legend says what solid and dotted mean", () => {
    const host = draw(2);
    expect([...host.querySelectorAll(".legend span")].map((s) => s.textContent)).toEqual(["running in this demo", "available on Databricks, not wired here"]);
  });
});

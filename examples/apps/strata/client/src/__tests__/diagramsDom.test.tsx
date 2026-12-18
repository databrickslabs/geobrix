// @vitest-environment jsdom
// What the diagrams draw, read from the rendered drawing at every reveal (not from the lines of the source, where a pill can hide).
import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { describe, expect, test } from "vitest";
import { parse } from "yaml";
import { readFileSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { diagrams } from "../registry";
import type { ActsFile } from "../shell/types";

const here = dirname(fileURLToPath(import.meta.url));
const acts = (parse(readFileSync(resolve(here, "../../../content/acts.yaml"), "utf8")) as ActsFile).acts;
const arch = acts.flatMap((a) => a.steps).filter((s) => s.kind === "architecture" && s.diagram);

function draw(name: string, reveal: number, reveals: number): Element {
  const host = document.createElement("div");
  host.innerHTML = renderToStaticMarkup(createElement(diagrams[name], { reveal, reveals }));
  return host;
}

describe("Lakehouse//RT is in Public Preview in every drawing", () => {
  test.each(arch.flatMap((s) => Array.from({ length: Math.max(1, s.reveals ?? 1) }, (_, r) => [s.id, s.diagram!, r, Math.max(1, s.reveals ?? 1)] as const)))("%s (%s) part %d draws no Beta by the RT engine", (_id, name, reveal, reveals) => {
    const dom = draw(name, reveal, reveals);
    const betas = [...dom.querySelectorAll("text")].filter((t) => /\bbeta\b/i.test(t.textContent ?? ""));
    for (const t of betas) {
      // The card or group the word is drawn in, and every group around it up to the drawing.
      for (let g = t.closest("g"); g; g = g.parentElement?.closest("g") ?? null) {
        const words = (g.textContent ?? "").replace(/\s+/g, " ");
        // A group that is the whole drawing, or a column of it, holds many things: only a card (a node) or a pill's own group counts.
        if (words.length > 160) break;
        expect(words, `"${t.textContent}" is drawn beside the RT engine`).not.toMatch(/Lakehouse\/\/RT|\bRT\b|real-time/i);
      }
    }
  });

  test("the RT card of the three-engines drawing says Public Preview", () => {
    const step = arch.find((s) => s.diagram === "three-engines" || s.id === "eng-one-copy")!;
    const last = Math.max(1, step.reveals ?? 1) - 1;
    const dom = draw(step.diagram!, last, last + 1);
    const card = [...dom.querySelectorAll("g")].find((g) => /Lakehouse\/\/RT/.test(g.textContent ?? "") && (g.textContent ?? "").length < 160);
    expect(card, "the RT card").toBeTruthy();
    expect(card!.textContent).toMatch(/Public Preview/);
  });
});

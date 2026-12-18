import { readFileSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { expect, test } from "vitest";

const STYLES = resolve(dirname(fileURLToPath(import.meta.url)), "../styles");
const css = (f: string) => readFileSync(resolve(STYLES, f), "utf8");

// The declarations of the rule whose selector is exactly `selector`.
function rule(sheet: string, selector: string): string {
  const escaped = selector.replace(/\./g, "\\.");
  const m = sheet.match(new RegExp(`(?:^|\\})\\s*${escaped}\\s*\\{([^}]*)\\}`, "m"));
  return m ? m[1] : "";
}

test("the chrome row spans the full width on every step, so its left offset is the same", () => {
  // The hub's .wrap centres a 1200px column; the shell's chrome must not inherit that.
  expect(rule(css("hub.css"), ".wrap")).toMatch(/max-width/);
  expect(rule(css("shell.css"), ".chrome-row.wrap")).toMatch(/max-width:\s*none/);
});

test("shell.css loads after hub.css", () => {
  const main = readFileSync(resolve(STYLES, "../main.tsx"), "utf8");
  expect(main.indexOf("hub.css")).toBeGreaterThan(-1);
  expect(main.indexOf("shell.css")).toBeGreaterThan(main.indexOf("hub.css"));
});

test("every step dot has a hit area of at least 24px", () => {
  expect(rule(css("shell.css"), ".dot")).toMatch(/width:\s*24px/);
  expect(rule(css("shell.css"), ".dot")).toMatch(/height:\s*24px/);
});

test("an architecture diagram scales to the room under the copy, so a step shows whole", () => {
  expect(rule(css("shell.css"), ".stage-arch .dg")).toMatch(/height:\s*100%/);
  expect(rule(css("shell.css"), ".stage-arch .dg-body > svg")).toMatch(/flex:\s*1 1 0/);
  expect(rule(css("shell.css"), ".stage-arch .dg-body > svg")).toMatch(/min-height:\s*0/);
  // The smallest label is 10 units of 1240: 1228px of drawing (a 1280px window) keeps it at 9.9px; a narrower window scrolls.
  expect(rule(css("shell.css"), ".stage-arch .dg-body > svg")).toMatch(/min-width:\s*1228px/);
  expect(rule(css("shell.css"), ".stage-arch .dg")).toMatch(/overflow:\s*auto/);
});

test("diagrams.css loads after hub.css and before shell.css", () => {
  const main = readFileSync(resolve(STYLES, "../main.tsx"), "utf8");
  expect(main.indexOf("diagrams.css")).toBeGreaterThan(main.indexOf("hub.css"));
  expect(main.indexOf("diagrams.css")).toBeLessThan(main.indexOf("shell.css"));
});

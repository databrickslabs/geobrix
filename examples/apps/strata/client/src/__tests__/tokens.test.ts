import { readFileSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, test } from "vitest";

const STYLES = resolve(dirname(fileURLToPath(import.meta.url)), "../styles");
const read = (f: string) => readFileSync(resolve(STYLES, f), "utf8");
const TOKENS = read("tokens.css");
const VAR = /(--[\w-]+)\s*:\s*([^;]+);/g;
const HEX = /#[0-9a-fA-F]{3}(?:[0-9a-fA-F]{3})?(?:[0-9a-fA-F]{2})?(?![\w-])/g;

const REQUIRED = [
  "--bg", "--chrome", "--panel", "--panel-2", "--border", "--border-strong",
  "--text", "--text-muted", "--text-faint", "--lava", "--focus", "--accent-text",
  "--tint-spatial", "--tint-geobrix", "--tint-examples", "--tint-spokes", "--tint-partners", "--tint-stories",
  "--access-public", "--access-login", "--logo-bg", "--logo-ink",
];
const TEXT = ["--text", "--text-muted", "--text-faint", "--accent-text"];
const SURFACES = ["--bg", "--chrome", "--panel", "--panel-2"];
const UI = ["--border-strong", "--lava", "--focus", "--tint-spatial", "--tint-geobrix", "--tint-examples",
  "--tint-spokes", "--tint-partners", "--tint-stories", "--access-public", "--access-login"];

function block(theme: string): Record<string, string> {
  const m = TOKENS.match(new RegExp(`:root\\[data-theme="${theme}"\\]\\s*\\{([\\s\\S]*?)\\}`));
  if (!m) throw new Error(`missing :root[data-theme=${theme}] block`);
  return Object.fromEntries([...m[1].matchAll(VAR)].map((x) => [x[1], x[2].trim()]));
}

function luminance(hex: string): number {
  const h = hex.replace("#", "");
  const [r, g, b] = [0, 2, 4].map((i) => parseInt(h.slice(i, i + 2), 16) / 255)
    .map((c) => (c <= 0.03928 ? c / 12.92 : ((c + 0.055) / 1.055) ** 2.4));
  return 0.2126 * r + 0.7152 * g + 0.0722 * b;
}

function contrast(a: string, b: string): number {
  const [hi, lo] = [luminance(a), luminance(b)].sort((x, y) => y - x);
  return (hi + 0.05) / (lo + 0.05);
}

const round = (n: number) => Math.round(n * 100) / 100;

test("both themes define the same variables", () => {
  expect(Object.keys(block("dark")).sort()).toEqual(Object.keys(block("light")).sort());
});

test("the required tokens are present", () => {
  expect(REQUIRED.filter((k) => !(k in block("dark")))).toEqual([]);
});

describe.each(["dark", "light"])("%s theme", (theme) => {
  test("text meets AA on every surface", () => {
    const t = block(theme);
    const fails = TEXT.flatMap((fg) => SURFACES.filter((bg) => contrast(t[fg], t[bg]) < 4.5).map((bg) => [fg, bg, round(contrast(t[fg], t[bg]))]));
    expect(fails).toEqual([]);
  });

  test("UI colours meet 3:1 on every surface", () => {
    const t = block(theme);
    const fails = UI.flatMap((fg) => SURFACES.filter((bg) => contrast(t[fg], t[bg]) < 3).map((bg) => [fg, bg, round(contrast(t[fg], t[bg]))]));
    expect(fails).toEqual([]);
  });

  test("the diagram stage meets AA", () => {
    const t = block(theme);
    for (const fg of ["--dg-text", "--dg-muted", "--dg-faint"]) expect(contrast(t[fg], t["--dg-bg"])).toBeGreaterThanOrEqual(4.5);
    expect(contrast(t["--dg-lava"], t["--dg-bg"])).toBeGreaterThanOrEqual(3);
  });

  test("the logo chip meets AA", () => {
    const t = block(theme);
    expect(contrast(t["--logo-ink"], t["--logo-bg"])).toBeGreaterThanOrEqual(4.5);
  });
});

test.each(["hub.css", "shell.css"])("%s uses tokens, not raw hex", (f) => {
  expect(read(f).match(HEX) ?? []).toEqual([]);
});

import { readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import type { Page } from "@playwright/test";
import { parse } from "yaml";

const here = path.dirname(fileURLToPath(import.meta.url));

export type Kind = "architecture" | "map" | "panel";
export interface StepDef {
  act: string;
  id: string;
  kind: Kind;
  overMap: boolean;
  reveals: number;
}
/** One position of the talk: a step, and for an architecture step, which reveal. */
export interface Position extends StepDef {
  index: number;
  reveal: number;
}

interface ActsYaml {
  acts: { id: string; steps: { id: string; kind: Kind; over_map?: boolean; reveals?: number }[] }[];
}

/** The steps of the act script, in the order the arrow keys walk them. */
export function steps(): StepDef[] {
  const file = parse(readFileSync(path.resolve(here, "../content/acts.yaml"), "utf8")) as ActsYaml;
  return file.acts.flatMap((a) =>
    a.steps.map((s) => ({ act: a.id, id: s.id, kind: s.kind, overMap: !!s.over_map, reveals: s.kind === "architecture" ? Math.max(1, s.reveals ?? 1) : 1 })),
  );
}

export function positions(): Position[] {
  const out: Position[] = [];
  for (const s of steps()) for (let r = 0; r < s.reveals; r++) out.push({ ...s, index: out.length, reveal: r });
  return out;
}

export const RECORDING = "e2e";
export const VIEWPORTS = [
  { width: 1280, height: 720 },
  { width: 1920, height: 1080 },
] as const;
export const THEMES = ["dark", "light"] as const;
export type Theme = (typeof THEMES)[number];

export interface Watch {
  errors: string[];
}

/** Collects console errors and uncaught page errors. */
export function watch(page: Page): Watch {
  const w: Watch = { errors: [] };
  page.on("console", (m) => {
    if (m.type() === "error") w.errors.push(`console: ${m.text()}`);
  });
  page.on("pageerror", (e) => w.errors.push(`pageerror: ${e.message}`));
  return w;
}

/** Opens the app in recorded mode on the committed recording, in a theme, at a step. */
export async function openApp(page: Page, o: { theme?: Theme; hash?: string; query?: string } = {}): Promise<void> {
  await page.addInitScript((theme) => {
    try {
      // Only the first visit of a page: a reload keeps the theme the presenter chose.
      if (!window.localStorage.getItem("strata-theme")) window.localStorage.setItem("strata-theme", theme);
    } catch {
      // storage blocked: the dark default stands
    }
  }, o.theme ?? "dark");
  await page.goto(`/?recorded=${RECORDING}${o.query ? `&${o.query}` : ""}${o.hash ?? "#basin/0"}`);
  await page.locator(".app").waitFor();
  await ready(page);
}

/** The `data-request` of the app: it counts steps taken, so a change says the next step is drawn. */
export const requestOf = (page: Page) => page.locator(".app").getAttribute("data-request");

/**
 * The step has what it shows: no panel in the stage is still loading (`data-state="loading"`), and a map step has drawn
 * its layers (`data-applied`). Waits on the page, not on the clock.
 */
export async function dataReady(page: Page): Promise<void> {
  await page.waitForFunction(() => {
    if (document.querySelectorAll('.stage [data-state="loading"]').length > 0) return false;
    const layer = document.querySelector<HTMLElement>(".map-layer");
    if (layer?.classList.contains("is-visible") && layer.dataset.layers) return (layer.dataset.applied ?? "") !== "";
    return true;
  });
}

/** The step is drawn and still: its data is in and its entrance animation (250 ms) is over. */
export async function ready(page: Page): Promise<void> {
  await dataReady(page);
  await settled(page);
}

/** Presses a key and waits for the step to change and be ready. */
export async function press(page: Page, key: string): Promise<void> {
  const before = await requestOf(page);
  await page.keyboard.press(key);
  await page.waitForFunction((b) => document.querySelector(".app")?.getAttribute("data-request") !== b, before);
  await ready(page);
}

/** The step's entrance animation is over: a card still sliding in sits a few pixels low and would read as overflow. */
export async function settled(page: Page): Promise<void> {
  await page.waitForFunction(() => {
    const s = document.querySelector(".stage");
    if (!s) return false;
    const cs = getComputedStyle(s);
    return cs.opacity === "1" && (cs.transform === "none" || cs.transform === "matrix(1, 0, 0, 1, 0, 0)");
  });
}

export interface Overflow {
  where: string;
  detail: string;
}

/**
 * Everything that would make a scrollbar, or hide part of a step: the page, the stage, any scrolling element in it, and
 * any card of the step that sticks out of the stage.
 */
export async function overflows(page: Page): Promise<Overflow[]> {
  await settled(page);
  return page.evaluate(() => {
    const out: { where: string; detail: string }[] = [];
    const over = (el: Element) => {
      const e = el as HTMLElement;
      return e.scrollHeight > e.clientHeight + 1 || e.scrollWidth > e.clientWidth + 1;
    };
    const name = (el: Element) => `${el.tagName.toLowerCase()}${el.className && typeof el.className === "string" ? "." + el.className.trim().split(/\s+/).join(".") : ""}`;
    const size = (el: Element) => {
      const e = el as HTMLElement;
      return `scroll ${e.scrollWidth}x${e.scrollHeight} in ${e.clientWidth}x${e.clientHeight}`;
    };
    const root = document.scrollingElement as HTMLElement;
    for (const el of [root, document.body, document.querySelector(".app"), document.querySelector(".stage-host")]) {
      if (el && over(el)) out.push({ where: name(el), detail: size(el) });
    }
    const host = document.querySelector(".stage-host") as HTMLElement | null;
    const stage = document.querySelector(".stage") as HTMLElement | null;
    if (!stage || !host) return [{ where: "stage", detail: "no stage on the page" }];
    const hr = host.getBoundingClientRect();
    for (const el of [stage, ...stage.querySelectorAll("*")]) {
      const cs = getComputedStyle(el);
      if ((cs.overflowY === "auto" || cs.overflowY === "scroll" || cs.overflowX === "auto" || cs.overflowX === "scroll") && over(el)) {
        out.push({ where: name(el), detail: size(el) });
      }
    }
    // A card or heading that reaches past the stage is cut off by it, with no scrollbar to say so.
    const parts = stage.querySelectorAll(".card, .dg, .dg-body > *, .panel-head, .panel-body, .caption, .dg-headline, .dg-lead");
    for (const el of parts) {
      const r = el.getBoundingClientRect();
      if (r.width === 0 || r.height === 0) continue;
      if (r.bottom > hr.bottom + 1 || r.right > hr.right + 1 || r.left < hr.left - 1 || r.top < hr.top - 1) {
        out.push({ where: name(el), detail: `box ${Math.round(r.left)},${Math.round(r.top)} to ${Math.round(r.right)},${Math.round(r.bottom)} outside the stage ${Math.round(hr.left)},${Math.round(hr.top)} to ${Math.round(hr.right)},${Math.round(hr.bottom)}` });
      }
    }
    return out;
  });
}

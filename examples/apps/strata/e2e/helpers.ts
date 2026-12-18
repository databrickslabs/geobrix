import { readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import type { Page, Route } from "@playwright/test";
import { parse } from "yaml";
import { slug } from "../scripts/slug.mjs";

const here = path.dirname(fileURLToPath(import.meta.url));

export type Kind = "architecture" | "map" | "panel";
export interface StepDef {
  act: string;
  id: string;
  /** What the step is called in the drawer (the footer and the link use its label). */
  title: string;
  /** What the step is called (its label, else its title): the link and the footer name it. */
  label: string;
  kind: Kind;
  overMap: boolean;
  reveals: number;
  /** The stage the step opens at. */
  start: number;
}
/** One position of the talk: a step, and for an architecture step, which reveal. */
export interface Position extends StepDef {
  index: number;
  reveal: number;
}

interface ActsYaml {
  acts: { id: string; steps: { id: string; title: string; label?: string; kind: Kind; over_map?: boolean; reveals?: number; reveal_start?: number }[] }[];
}

/** The steps of the act script, in the order the arrow keys walk them. */
export function steps(): StepDef[] {
  const file = parse(readFileSync(path.resolve(here, "../content/acts.yaml"), "utf8")) as ActsYaml;
  return file.acts.flatMap((a) =>
    a.steps.map((s) => ({ act: a.id, id: s.id, title: s.title, label: s.label ?? s.title, kind: s.kind, overMap: !!s.over_map, reveals: s.kind === "architecture" ? Math.max(1, s.reveals ?? 1) : 1, start: s.kind === "architecture" ? s.reveal_start ?? 0 : 0 })),
  );
}

export function positions(): Position[] {
  const out: Position[] = [];
  for (const s of steps()) for (let r = s.start; r < s.reveals; r++) out.push({ ...s, index: out.length, reveal: r });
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

// 1 x 1 PNGs, one colour for each basemap service: a tile the tests can tell apart, with no request leaving the machine.
const TILES: Record<string, string> = {
  World_Light_Gray_Base: "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGN49uwZAAVoArMCxcTLAAAAAElFTkSuQmCC",
  World_Dark_Gray_Base: "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGPQ0tICAAEAAH/YikUSAAAAAElFTkSuQmCC",
  World_Imagery: "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGOwirICAAGgAM+bhY7MAAAAAElFTkSuQmCC",
  World_Topo_Map: "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGO4eXIxAATEAkbBGB89AAAAAElFTkSuQmCC",
};

/** The basemap provider, as the tests see it: every request to it, and whether it answers. */
export interface Provider {
  /** The URL of each tile the page asked for. */
  urls: string[];
  /** From now on the requests fail, as on a network that blocks the provider. */
  block(): void;
  /** From now on the requests are answered with a local tile. */
  serve(): void;
}
const providers = new WeakMap<Page, Provider>();

/**
 * Keeps the real basemap provider off the network: every request to it is answered with a local tile (or fails, after
 * `block()`), whatever the test. `openApp` calls it first, so no test reaches the internet for a map.
 */
export async function routeProvider(page: Page, o: { blocked?: boolean } = {}): Promise<Provider> {
  const known = providers.get(page);
  if (known) return known;
  let blocked = !!o.blocked;
  const urls: string[] = [];
  const handle = async (route: Route) => {
    const url = route.request().url();
    urls.push(url);
    if (blocked) return route.abort("failed");
    const service = /\/services\/(?:Canvas\/)?(\w+)\/MapServer\//.exec(url)?.[1] ?? "";
    return route.fulfill({ status: 200, contentType: "image/png", headers: { "access-control-allow-origin": "*" }, body: Buffer.from(TILES[service] ?? TILES.World_Light_Gray_Base, "base64") });
  };
  // On the context: the map may ask from a worker, which a page route does not see.
  await page.context().route(/^https:\/\/[\w.-]*arcgisonline\.com\//, handle);
  const p: Provider = { urls, block: () => (blocked = true), serve: () => (blocked = false) };
  providers.set(page, p);
  return p;
}

/**
 * Opens the app in recorded mode on the committed recording, in a theme, at a step. A first visit has "Build diagrams step by step" ON, so the tests that walk the
 * stages of a diagram do; `stepByStep: false` leaves the setting as a presenter finds it (off: every diagram opens built).
 */
export async function openApp(page: Page, o: { theme?: Theme; hash?: string; query?: string; blockProvider?: boolean; recorded?: boolean; stepByStep?: boolean } = {}): Promise<void> {
  await routeProvider(page, { blocked: o.blockProvider });
  if (o.stepByStep !== false) {
    await page.addInitScript(() => {
      try {
        // Only the first visit of a page, like the theme: a test that turns the setting off keeps it off through a reload.
        if (!window.localStorage.getItem("strata-step-by-step")) window.localStorage.setItem("strata-step-by-step", "1");
      } catch {
        // storage blocked: the setting stays off
      }
    });
  }
  await page.addInitScript((theme) => {
    try {
      // Only the first visit of a page: a reload keeps the theme the presenter chose.
      if (!window.localStorage.getItem("strata-theme")) window.localStorage.setItem("strata-theme", theme);
    } catch {
      // storage blocked: the dark default stands
    }
  }, o.theme ?? "dark");
  const first = o.recorded === false ? "" : `recorded=${RECORDING}`;
  await page.goto(`/?${first}${first && o.query ? "&" : ""}${o.query ?? ""}${o.hash ?? hashOf(steps()[0].id)}`);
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

/**
 * What the two preset AOIs are, from the files that define them: the polygon's centre (config/*_aoi.json) and the numbers of the
 * screening report (fixtures/engines), which the recorded answers repeat. Nothing here is a number written into a test.
 */
export function aoiFacts(name: "hero" | "escarpment") {
  const app = path.resolve(here, "..");
  const ring = (JSON.parse(readFileSync(path.join(app, "config", `${name}_aoi.json`), "utf8")) as { coordinates: number[][][] }).coordinates[0];
  const xs = ring.map((p) => p[0]);
  const ys = ring.map((p) => p[1]);
  const report = JSON.parse(readFileSync(path.join(app, "fixtures", "engines", name === "hero" ? "screen_aoi.json" : "screen_aoi_escarpment.json"), "utf8")) as { metric: string; value: number }[];
  const by = (m: string) => report.find((r) => r.metric === m)!.value;
  const acres = (v: number) => `${v.toLocaleString("en-US", { minimumFractionDigits: 1, maximumFractionDigits: 1 })} acres`;
  return {
    centre: [(Math.min(...xs) + Math.max(...xs)) / 2, (Math.min(...ys) + Math.max(...ys)) / 2] as [number, number],
    /** The lease's own box: west, south, east, north. */
    box: { w: Math.min(...xs), s: Math.min(...ys), e: Math.max(...xs), n: Math.max(...ys) },
    wells: by("wells_total"),
    /** The first stat card: acres over a 10% slope, as the card writes it. */
    steepAcres: acres(by("slope_gt_10pct_acres")),
  };
}

/** The hash of a step by its id: `#<topic>/<label>`, both in link form, as the app writes it. */
export function hashOf(id: string): string {
  const s = steps().find((x) => x.id === id);
  if (!s) throw new Error(`no step ${id}`);
  return `#${s.act}/${slug(s.label)}`;
}

/** The hash of a topic's first step. */
export function topicHash(act: string): string {
  const s = steps().find((x) => x.act === act);
  if (!s) throw new Error(`no topic ${act}`);
  return hashOf(s.id);
}

/** The map steps of the script, with their hash. */
export function mapSteps(): { id: string; hash: string }[] {
  return steps().filter((s) => s.kind === "map").map((s) => ({ id: s.id, hash: hashOf(s.id) }));
}

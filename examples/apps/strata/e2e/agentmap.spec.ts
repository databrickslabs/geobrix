// The Genie Agent's answer on the map, from the committed recording: drawn as it comes with no request beyond the question; a focus on a layer the step draws
// and the temporary layer where it does not; the legend's switch, Clear and ×; a theme switch keeps the focus.
import AxeBuilder from "@axe-core/playwright";
import { expect, test, type Page } from "@playwright/test";
import { hashOf, openApp, overflows, THEMES, VIEWPORTS, watch } from "./helpers";

const surface = (page: Page) => page.locator(".map-surface").first();
const ask = async (page: Page, id: string) => {
  await page.locator(`button[data-question="${id}"]`).click();
  await expect(page.locator(".agent")).toHaveAttribute("data-state", "done");
};
const legendIds = (page: Page) => page.locator(".map-legend li[data-layer]").evaluateAll((els) => els.map((e) => e.getAttribute("data-layer")));
const serious = async (page: Page) =>
  (await new AxeBuilder({ page }).analyze()).violations.filter((v) => v.impact === "serious" || v.impact === "critical").map((v) => `${v.id}: ${v.nodes.slice(0, 3).map((n) => n.target.join(" ")).join(" | ")}`);
const attr = async (page: Page, name: string) => (await surface(page).getAttribute(name)) ?? "";
const go = async (page: Page, id: string) => {
  await page.evaluate((h) => (window.location.hash = h), hashOf(id));
  await expect(page.locator(".app")).toHaveAttribute("data-step", id);
};
/** Every call the page makes to the app server from now on, as "METHOD /path". */
function calls(page: Page): string[] {
  const out: string[] = [];
  page.on("request", (r) => {
    const u = new URL(r.url());
    if (u.pathname.startsWith("/api/") && !u.pathname.startsWith("/api/rehearse/")) out.push(`${r.method()} ${u.pathname}`);
  });
  return out;
}

test("an answer that carries ids only (the new pads) is drawn on the Genie step from the bundled lookup, with no request beyond the question", async ({ page }) => {
  const w = watch(page);
  await openApp(page, { hash: hashOf("agent-genie"), stepByStep: false });
  await page.waitForTimeout(800);
  const seen = calls(page);
  await page.locator('button[data-question="q3"]').click();
  await expect(page.locator(".agent-table tbody tr")).toHaveCount(60);
  await expect(page.locator(".agent-result .panel-note").first()).toHaveText("First 60 rows of 392");
  await expect.poll(() => attr(page, "data-answer-places")).toBe("60");
  await expect(page.locator(".agent-places")).toContainText("Genie sent only part of the rows");
  const entry = page.locator('.map-legend li[data-layer="answer"]');
  await expect(entry).toContainText("Genie Agent answer");
  await expect(entry).toContainText("A place the answer names");
  await expect(page.locator('.map-legend .lg-group[data-role="agent"]')).toHaveText("Genie Agent");
  // Apart from the question, the page read the ground of the Genie step's own map (the tiles) and what the layer the question names needs (the new ground's tables): the places themselves need no query.
  expect(seen.filter((c) => !c.startsWith("GET /api/pmtiles/"))).toEqual(["POST /api/genie/default/messages", "POST /api/analytics/query/change_polygons", "POST /api/analytics/query/change_summary"]);
  expect(w.errors, "console errors").toEqual([]);
});

test("the temporary layer's switch hides it, and its × takes it off the map while the dock keeps the answer", async ({ page }) => {
  await openApp(page, { hash: hashOf("agent-genie"), stepByStep: false });
  await page.locator('button[data-question="q12"]').click();
  await expect.poll(() => attr(page, "data-answer-places")).toBe("10");
  const entry = page.locator('.map-legend li[data-layer="answer"]');
  await entry.locator("button.lg-toggle").click();
  await expect.poll(() => attr(page, "data-hidden-parts")).toContain("deck:answer");
  await entry.locator("button.lg-toggle").click();
  await entry.locator("button.lg-close").click();
  await expect.poll(() => attr(page, "data-answer-places")).toBe("");
  await expect(page.locator(".agent-table tbody tr").first()).toBeVisible();
  await expect(page.locator(".agent-places")).toHaveText("Not on the map now.");
});

test("a wells answer focuses the wells of a step that draws them, falls back to a layer of its own where they are off, and comes back on the Agent step", async ({ page }) => {
  const w = watch(page);
  await openApp(page, { hash: hashOf("eng-tiles"), stepByStep: false });
  const seen = calls(page);
  await page.keyboard.press("/");
  await page.locator('button[data-question="q7"]').click();
  await expect(page.locator(".agent")).toHaveAttribute("data-state", "done");
  await expect.poll(() => attr(page, "data-focus")).toBe("wells:16");
  expect(await attr(page, "data-answer-places")).toBe("");
  const wells = page.locator('.map-legend li[data-layer="wells"]');
  await expect(wells.locator(".lg-focus")).toContainText("focused by Genie Agent (16 of 16)");
  await expect(page.locator(".agent-places")).toHaveText("Focused on the map: Wells, 16 of 16 rows.");
  // A theme switch makes the layers again; the focus is drawn again over them.
  await page.getByRole("button", { name: "Switch to light theme" }).click();
  // The light canvas is the map made again: wait for it, so the poll below cannot pass on the focus of the old draw.
  await expect(surface(page)).toHaveAttribute("data-basemap", "light");
  await expect.poll(() => attr(page, "data-focus")).toBe("wells:16");
  // The legend switches the wells off: the same rows are drawn as the temporary layer, and come back as the focus.
  // (Where the step also draws the lease's wells, those take the focus once the basin's are off: both go off.)
  const lease = page.locator('.map-legend li[data-layer="lease_wells"]');
  await wells.locator("button.lg-toggle").click();
  if ((await lease.count()) > 0) await lease.locator("button.lg-toggle").click();
  await expect.poll(() => attr(page, "data-answer-places")).toBe("16");
  expect(await attr(page, "data-focus")).toBe("");
  await wells.locator("button.lg-toggle").click();
  if ((await lease.count()) > 0) await lease.locator("button.lg-toggle").click();
  await expect.poll(() => attr(page, "data-focus")).toBe("wells:16");
  // Another map draws none of it, and this one opens with its own layers when the presenter comes back; the Agent step draws the answer again, focused.
  await go(page, "tel-replay");
  expect(await attr(page, "data-answer-places")).toBe("");
  expect(await attr(page, "data-focus")).toBe("");
  await go(page, "eng-tiles");
  expect(await attr(page, "data-focus")).toBe("");
  await go(page, "agent-genie");
  await expect.poll(() => attr(page, "data-focus")).toBe("wells:16");
  await wells.locator("button.lg-clear").click();
  await expect.poll(() => attr(page, "data-focus")).toBe("");
  expect(seen.filter((c) => c === "POST /api/genie/default/messages")).toHaveLength(1);
  expect(w.errors, "console errors").toEqual([]);
});

test("an earlier question is shown again from the dock, with no second question", async ({ page }) => {
  await openApp(page, { hash: hashOf("agent-genie"), stepByStep: false });
  const seen = calls(page);
  await page.locator('button[data-question="q12"]').click();
  await expect.poll(() => attr(page, "data-answer-places")).toBe("10");
  await page.locator('button[data-question="q3"]').click();
  await expect.poll(() => attr(page, "data-answer-places")).toBe("60");
  await page.locator("button.agent-earlier").first().click();
  await expect.poll(() => attr(page, "data-answer-places")).toBe("10");
  expect(seen.filter((c) => c === "POST /api/genie/default/messages")).toHaveLength(2);
});

const SHAPES: { id: string; role: string; count: string; swatch: string }[] = [
  { id: "q1", role: "geometry", count: "1", swatch: "An area the answer names" },
  { id: "q2", role: "lease", count: "2", swatch: "An area the answer names" },
  { id: "q5", role: "huc12", count: "3", swatch: "A place the answer names" },
  { id: "q8", role: "gauge", count: "4", swatch: "A place the answer names" },
  { id: "q11", role: "box", count: "10", swatch: "An area the answer names" },
  { id: "q12", role: "cell", count: "10", swatch: "An area the answer names" },
];
for (const s of SHAPES) {
  test(`${s.id}: the recorded answer is drawn from its ${s.role} column on the Genie step: ${s.count} on the map with no click, and the legend says what they are`, async ({ page }) => {
    await openApp(page, { hash: hashOf("agent-genie"), stepByStep: false });
    await ask(page, s.id);
    await expect.poll(() => attr(page, "data-answer-places")).toBe(s.count);
    await expect(page.locator('.map-legend li[data-layer="answer"]')).toContainText(s.swatch);
    await expect(page.locator(".agent-places")).toContainText("on the map");
  });
}

// Q7's rows carry well ids and a place each: the wells are not on the Genie step, so the Agent turns them on and the answer is a focus on them, not a layer of its own.
test("q7: the recorded answer's well ids turn the wells on, and the 16 wells are a focus on them", async ({ page }) => {
  await openApp(page, { hash: hashOf("agent-genie"), stepByStep: false });
  await ask(page, "q7");
  await expect.poll(() => attr(page, "data-focus")).toBe("wells:16");
  expect(await attr(page, "data-answer-places")).toBe("");
  await expect(page.locator('.map-legend li[data-layer="wells"] .lg-focus')).toContainText("focused by Genie Agent (16 of 16)");
  await expect(page.locator(".agent-places")).toContainText("Focused on the map");
});

test("an answer with no places (counts by owner) keeps the table and puts nothing on the map, and says why", async ({ page }) => {
  await openApp(page, { hash: hashOf("agent-genie"), stepByStep: false });
  await ask(page, "q6");
  await expect(page.locator(".agent-table tbody tr").first()).toBeVisible();
  await expect(page.locator(".agent-places")).toContainText("No places in this answer");
  expect(await attr(page, "data-answer-places")).toBe("");
  expect(await attr(page, "data-focus")).toBe("");
  await expect(page.locator('.map-legend li[data-layer="answer"]')).toHaveCount(0);
  await expect(page.locator("button.agent-view")).toHaveCount(0);
});

for (const vp of VIEWPORTS) {
  test(`at ${vp.width}x${vp.height} the answer on the map fits: nothing cut off or scrolling, the dock clear of the legend and the caption`, async ({ page }) => {
    const w = watch(page);
    await page.setViewportSize(vp);
    await openApp(page, { hash: hashOf("agent-genie"), stepByStep: false });
    await ask(page, "q7");
    await expect.poll(() => attr(page, "data-focus")).toBe("wells:16");
    await page.waitForTimeout(1200);
    expect(await overflows(page)).toEqual([]);
    const box = async (sel: string) => {
      await expect(page.locator(sel).first()).toBeVisible();
      return (await page.locator(sel).first().boundingBox())!;
    };
    const d = await box(".genie-dock");
    for (const sel of [".map-legend .lg-list", ".map-legend .lg-head", ".caption"]) {
      const o = await box(sel);
      expect(d.x >= o.x + o.width || o.x >= d.x + d.width || d.y >= o.y + o.height || o.y >= d.y + d.height, `the dock is clear of ${sel}`).toBe(true);
    }
    expect(w.errors, "console errors").toEqual([]);
  });
}

for (const theme of THEMES) {
  test(`axe: the answer on the map with the dock open, the whole page, ${theme} theme`, async ({ page }) => {
    await openApp(page, { theme, hash: hashOf("agent-genie"), stepByStep: false });
    await ask(page, "q12");
    await expect.poll(() => attr(page, "data-answer-places")).toBe("10");
    await expect(page.locator(".genie-dock")).toHaveAttribute("data-state", "open");
    await page.waitForTimeout(1000);
    expect(await serious(page)).toEqual([]);
  });
}

// The ground under the answer: quiet context the places stand on (the basin's relief, the two counties, the two leases), listed in the legend under Context.
test("the answer stands on the step's context, and a hidden context layer loads no tile", async ({ page }) => {
  const w = watch(page);
  await openApp(page, { hash: hashOf("agent-genie"), stepByStep: false, query: "e2e=1" });
  await ask(page, "q12");
  await expect.poll(() => attr(page, "data-answer-places")).toBe("10");
  // the answer first, under the point of the step; the ground after it, under Context
  await expect.poll(() => legendIds(page), { timeout: 30000 }).toEqual(expect.arrayContaining(["answer", "counties", "leases", "relief_basin", "wells_dim", "pipelines_dim"]));
  expect((await page.locator(".map-legend .lg-group").allTextContents()).join("|")).toMatch(/Genie Agent.*Context/);
  await expect.poll(() => attr(page, "data-style-layers")).toContain("strata-relief_basin");
  await expect(surface(page)).toHaveAttribute("data-lease-labels", /Lease A/);

  // each can be switched; the answer stays
  await page.locator('.map-legend li[data-layer="leases"] button.lg-toggle').click();
  await expect.poll(() => attr(page, "data-hidden-parts")).toContain("deck:leases");
  await expect(surface(page)).toHaveAttribute("data-lease-labels", "");
  await page.locator('.map-legend li[data-layer="counties"] button.lg-toggle').click();
  await expect.poll(() => attr(page, "data-hidden-parts")).toContain("deck:counties");
  await page.locator('.map-legend li[data-layer="relief_basin"] button.lg-toggle').click();
  await expect.poll(() => page.evaluate(() => (window as unknown as { __strataMap: { getLayoutProperty(id: string, p: string): string | undefined } }).__strataMap.getLayoutProperty("strata-relief_basin", "visibility"))).toBe("none");
  expect(await attr(page, "data-answer-places")).toBe("10");
  await page.waitForTimeout(1000);
  const asked: string[] = [];
  page.on("request", (r) => {
    const m = /\/api\/pmtiles\/(\w+)\.pmtiles/.exec(r.url());
    if (m && r.headers().range && !/bytes=0-/.test(r.headers().range ?? "")) asked.push(m[1]);
  });
  await page.evaluate(() => {
    const m = (window as unknown as { __strataMap: { getCanvas(): HTMLCanvasElement; unproject(p: number[]): { lng: number; lat: number }; jumpTo(o: object): void } }).__strataMap;
    m.jumpTo({ center: m.unproject([m.getCanvas().clientWidth * 1.4, m.getCanvas().clientHeight * 0.5]) });
  });
  await page.waitForTimeout(1500);
  expect(asked.filter((a) => a === "relief_basin"), "no tile of the hidden relief is asked for").toEqual([]);
  for (const id of ["relief_basin", "leases", "counties"]) await page.locator(`.map-legend li[data-layer="${id}"] button.lg-toggle`).click();
  await expect.poll(() => attr(page, "data-hidden-parts")).toBe("");
  expect(w.errors, "console errors").toEqual([]);
});

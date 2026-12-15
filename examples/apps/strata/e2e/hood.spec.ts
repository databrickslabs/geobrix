// Under the hood, per component: a marker on a diagram node, on a map layer and on a panel figure, each opening the drawer at its
// entry; the step's header button; and none of it moves anything.
import AxeBuilder from "@axe-core/playwright";
import { expect, test, type Page } from "@playwright/test";
import { openApp, overflows, press, ready, THEMES, VIEWPORTS } from "./helpers";

const mark = (page: Page, id: string) => page.locator(`.hood-mark[data-target-of="${id}"]`);
const dialog = (page: Page) => page.locator("dialog.hood-sheet");
const current = (page: Page) => dialog(page).locator('.hood-item[aria-current="true"]');

/** The sheet has finished sliding in: axe reads the colours of what is on screen, not of a fade. */
async function settledSheet(page: Page) {
  await page.evaluate(() => Promise.all((document.querySelector("dialog.hood-sheet")?.getAnimations() ?? []).map((a) => a.finished.catch(() => undefined))));
}

async function axeClean(page: Page, label: string) {
  const results = await new AxeBuilder({ page }).analyze();
  const bad = results.violations.filter((v) => v.impact === "serious" || v.impact === "critical");
  expect(bad.map((v) => `${v.id} (${v.impact}): ${v.nodes.slice(0, 3).map((n) => n.target.join(" ")).join(" | ")}`), label).toEqual([]);
}

test("a diagram node has a marker on it, always, where it has an entry, and one on a node not shown yet appears with it", async ({ page }) => {
  await openApp(page, { hash: "#raster/file-references" });
  await expect(mark(page, "operate")).toBeVisible();
  await expect(mark(page, "load")).toBeVisible();
  await expect(mark(page, "table")).toBeVisible();
  // The FILE card is revealed on the second part.
  await expect(mark(page, "file")).toHaveCount(0);
  await press(page, "ArrowRight");
  await expect(mark(page, "file")).toBeVisible({ timeout: 5000 });
  // A real button of 24 px or more, with the component's name.
  const box = (await mark(page, "operate").boundingBox())!;
  expect(box.width).toBeGreaterThanOrEqual(24);
  expect(box.height).toBeGreaterThanOrEqual(24);
  await expect(mark(page, "operate")).toHaveAttribute("aria-label", "Under the hood: Slope and hillshade per tile");
  expect(await mark(page, "operate").evaluate((el) => el.tagName)).toBe("BUTTON");
  // Nothing else on the diagram is marked.
  await expect(page.locator(".hood-layer .hood-mark")).toHaveCount(4);
});

test("the marker opens the drawer at the node's entry, with the focus on it; the list moves between components; Escape closes", async ({ page }) => {
  await openApp(page, { hash: "#raster/file-references" });
  await mark(page, "operate").focus();
  await expect(mark(page, "operate")).toBeFocused();
  await page.keyboard.press("Enter");
  await expect(dialog(page)).toBeVisible();
  await expect(current(page)).toHaveText("Operate");
  await expect(dialog(page).locator(".hood-entry-title")).toBeFocused();
  await expect(dialog(page).locator("pre code")).toContainText("rx.rst_slope(col");
  await expect(dialog(page).locator("pre code")).toContainText("rx.rst_hillshade(col");
  // The list: another component, and the step as a whole.
  await dialog(page).getByRole("button", { name: "Load", exact: true }).click();
  await expect(dialog(page).locator("pre code")).toContainText("rst_tooverlappingtiles");
  await dialog(page).getByRole("button", { name: "This step" }).click();
  await expect(dialog(page)).toContainText("The code is in the tabs");
  await page.keyboard.press("Escape");
  await expect(dialog(page)).toBeHidden();
});

test("a click on the node itself opens its entry too", async ({ page }) => {
  await openApp(page, { hash: "#raster/file-references" });
  await page.locator('[data-target="table"] rect').first().click();
  await expect(dialog(page)).toBeVisible();
  await expect(current(page)).toHaveText("Table");
  await expect(dialog(page).locator("pre code")).toContainText("RASTERS_COLUMNS");
});

test("a map layer in the layer list has a marker on hover or focus, which opens its entry", async ({ page }) => {
  await openApp(page, { hash: "#raster/imagery-and-slope" });
  const chip = page.locator('.legend-chip[data-layer="slope"]');
  await expect(chip).toBeVisible();
  // Faint at rest, there to be found; full on hover.
  await expect(mark(page, "slope")).toHaveCSS("opacity", "0.55");
  await chip.hover();
  await expect(mark(page, "slope")).toHaveCSS("opacity", "1");
  // The chip keeps its name while its marker is up: the marker's drawn chip is its own 20 px, not the legend chip's size, and the two
  // do not overlap.
  const drawn = await mark(page, "slope").evaluate((el) => {
    const cs = getComputedStyle(el, "::before");
    return { w: parseFloat(cs.width), h: parseFloat(cs.height) };
  });
  expect(drawn).toEqual({ w: 20, h: 20 });
  const overlap = await chip.evaluate((el) => {
    const range = document.createRange();
    range.selectNodeContents(el.querySelector(".legend-label")!);
    const t = range.getBoundingClientRect();
    const m = el.querySelector(".hood-mark")!.getBoundingClientRect();
    return { text: t.width, hit: t.left < m.right && t.right > m.left && t.top < m.bottom && t.bottom > m.top };
  });
  expect(overlap.text).toBeGreaterThan(30);
  expect(overlap.hit).toBe(false);
  await mark(page, "slope").click();
  await expect(dialog(page)).toBeVisible();
  await expect(current(page)).toHaveText("Slope");
  await expect(dialog(page).locator("pre code").first()).toContainText("rst_slope");
  await page.keyboard.press("Escape");
  // By keyboard: focus shows it.
  await mark(page, "imagery").focus();
  await expect(mark(page, "imagery")).toHaveCSS("opacity", "1");
  await page.keyboard.press("Enter");
  await expect(current(page)).toHaveText("Imagery");
  await expect(dialog(page).locator("pre code")).toContainText("rst_xyzpyramid");
  // A layer with no entry is not in the list (the vector layers of the basin step have none yet).
  await page.keyboard.press("Escape");
});

test("a panel figure has a marker on hover, which opens the SQL behind that number", async ({ page }) => {
  await openApp(page, { hash: "#raster/imagery-and-slope" });
  const stat = page.locator(".stat").first();
  await expect(stat).toBeVisible();
  const m = stat.locator(".hood-mark");
  await expect(m).toHaveCSS("opacity", "0.55");
  await stat.hover();
  await expect(m).toHaveCSS("opacity", "1");
  await expect(m).toHaveAttribute("aria-label", /Under the hood: Steep acres from pixels/);
  await m.click();
  await expect(dialog(page)).toBeVisible();
  await expect(dialog(page).locator("pre code").first()).toContainText("gbx_rst_fromfile");
  await expect(dialog(page).locator("pre code").first()).toContainText("gbx_rst_stats_partial");
  // Another number, another entry.
  await page.keyboard.press("Escape");
  const second = page.locator(".stat").nth(1);
  await second.hover();
  await second.locator(".hood-mark").click();
  await expect(current(page)).toHaveText("Disturbed");
  await expect(dialog(page).locator("pre code").first()).toContainText("gbx_rst_histogram");
});

test("the header button opens the drawer at the step, as U does", async ({ page }) => {
  await openApp(page, { hash: "#raster/imagery-and-slope" });
  await page.getByRole("button", { name: "Under the hood", exact: true }).click();
  await expect(dialog(page)).toBeVisible();
  await expect(current(page)).toHaveText("This step");
  await page.keyboard.press("Escape");
  await expect(dialog(page)).toBeHidden();
  await page.keyboard.press("u");
  await expect(dialog(page)).toBeVisible();
  await expect(current(page)).toHaveText("This step");
  await page.keyboard.press("u");
  await expect(dialog(page)).toBeHidden();
  // A step with no entry for any component has no markers (its header button still opens the sources of its claims).
  await page.goto("/?recorded=e2e#registration/complex-polygon");
  await page.locator(".app").waitFor();
  await ready(page);
  await expect(page.locator(".hood-mark")).toHaveCount(0);
});

for (const viewport of VIEWPORTS) {
  for (const theme of THEMES) {
    test(`nothing moves and nothing overlaps: ${theme} theme at ${viewport.width}x${viewport.height}`, async ({ page }) => {
      await page.setViewportSize(viewport);
      await openApp(page, { theme, hash: "#raster/file-references" });
      for (const hash of ["#raster/file-references", "#raster/imagery-and-slope", "#raster/3d-terrain"]) {
        await page.evaluate((h) => (window.location.hash = h), hash);
        await ready(page);
        await page.waitForTimeout(1900);
        const names = ".dg-kicker, .dg-headline, .dg-lead, .dg-progress, .kicker-sm, .caption-title, .caption-lead, .panel-title, .panel-lead, .stat, .legend-chip, .aoi-switch";
        const snap = () =>
          page.evaluate((sel) => [...document.querySelectorAll(sel)].map((e) => { const r = e.getBoundingClientRect(); return [e.className, Math.round(r.left), Math.round(r.top), Math.round(r.width), Math.round(r.height)]; }), names);
        const before = await snap();
        // Every marker shown at once, as on a hover of each: the layout is the same.
        await page.addStyleTag({ content: ".hood-mark { opacity: 1 !important; }" });
        expect(await snap(), `${hash}: markers do not move anything`).toEqual(before);
        // The header button meets no text of the heading.
        const hits = await page.evaluate((sel) => {
          const b = document.querySelector(".hood-button")?.getBoundingClientRect();
          if (!b) return ["no button"];
          const hit = (r: DOMRect) => r.width > 0 && r.left < b.right && r.right > b.left && r.top < b.bottom && r.bottom > b.top;
          // The text of each heading, not the box it sits in (a heading is as wide as its column).
          const lines = (e: Element) => {
            const range = document.createRange();
            range.selectNodeContents(e);
            return [...range.getClientRects()];
          };
          return [...document.querySelectorAll(sel)].filter((e) => !e.classList.contains("stat") && !e.classList.contains("legend-chip") && !e.classList.contains("aoi-switch")).filter((e) => lines(e).some(hit)).map((e) => e.className);
        }, names);
        expect(hits, `${hash}: the header button overlaps ${hits.join(", ")}`).toEqual([]);
        expect(await overflows(page), hash).toEqual([]);
      }
    });
  }
}

for (const theme of THEMES) {
  test(`axe is clean with the markers shown and the drawer open at a component, ${theme} theme`, async ({ page }) => {
    await openApp(page, { theme, hash: "#raster/file-references" });
    await page.waitForTimeout(1900);
    await axeClean(page, "diagram with markers");
    await mark(page, "operate").click();
    await expect(dialog(page)).toBeVisible();
    await settledSheet(page);
    await axeClean(page, "drawer at a component");
    await page.keyboard.press("Escape");
    for (const hash of ["#raster/imagery-and-slope", "#raster/3d-terrain"]) {
      await page.evaluate((h) => (window.location.hash = h), hash);
      await ready(page);
      await page.addStyleTag({ content: ".hood-mark { opacity: 1 !important; }" });
      await axeClean(page, `${hash} with markers shown`);
    }
  });
}

test("recorded mode sends no step report; going live sends them", async ({ page }) => {
  const reports: string[] = [];
  page.on("request", (r) => {
    if (r.url().includes("/api/rehearse/step")) reports.push(r.postData() ?? "");
  });
  await openApp(page, { hash: "#raster/file-references" });
  await press(page, "ArrowRight");
  await press(page, "ArrowRight");
  await press(page, "ArrowRight");
  expect(reports).toEqual([]);
  await page.keyboard.press("r");
  await expect(page.locator("footer.foot")).not.toContainText("recorded ·");
  await press(page, "ArrowRight");
  await expect.poll(() => reports.length).toBeGreaterThan(0);
  expect(JSON.parse(reports[reports.length - 1])).toMatchObject({ act: expect.any(String), step: expect.any(String) });
});

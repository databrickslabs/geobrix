// The footer's step dots: a step that builds in stages has smaller dots after its own, and its dot pulses until it is built.
import { expect, test, type Page } from "@playwright/test";
import AxeBuilder from "@axe-core/playwright";
import { openApp, overflows, positions, press, ready, steps, THEMES, topicHash, VIEWPORTS } from "./helpers";

/** The act whose footer has the most dots: its steps, and a smaller dot for each stage after the first. */
/** The stops the arrow keys make in an act: a step that opens at a later stage does not stop at the stages before it. */
const stopsIn = (act: string): number => positions().filter((p) => p.act === act).length;

function widestAct(): { act: string; dots: number; first: number } {
  const all = steps();
  let best = { act: "", dots: 0, first: 0 };
  for (const act of new Set(all.map((s) => s.act))) {
    const inAct = all.filter((s) => s.act === act);
    const dots = inAct.reduce((n, s) => n + s.reveals, 0);
    if (dots > best.dots) best = { act, dots, first: all.findIndex((s) => s.act === act) };
  }
  return best;
}

const major = (page: Page, n: number) => page.locator(".dots .dot").nth(n);

test("a step that builds in stages pulses its dot until its last stage, then stops", async ({ page }) => {
  await openApp(page, { hash: "#registration/formats" });
  const dot = major(page, 1);
  await expect(dot).toHaveClass(/is-building/);
  await expect(dot).toHaveAttribute("aria-label", /builds in 3 parts, 1 shown/);
  const minors = page.locator(".dots .minor");
  await expect(minors).toHaveCount(2 + 3 + 2);
  await expect(page.locator(".dots .minor.is-on")).toHaveCount(0);
  await press(page, "ArrowRight");
  await expect(dot).toHaveClass(/is-building/);
  await expect(dot).toHaveAttribute("aria-label", /2 shown/);
  await expect(page.locator(".dots .minor.is-on")).toHaveCount(1);
  await press(page, "ArrowRight");
  await expect(dot).not.toHaveClass(/is-building/);
  await expect(dot).toHaveAttribute("aria-label", /3 shown/);
  await expect(page.locator(".dots .minor.is-on")).toHaveCount(2);
  // Back one stage: it builds again.
  await press(page, "ArrowLeft");
  await expect(dot).toHaveClass(/is-building/);
  // A step with no stages never pulses.
  await page.locator(".dots .dot").nth(2).click();
  await ready(page);
  await expect(page.locator(".dots .is-building")).toHaveCount(0);
});

test("the pulse runs, and with reduced motion it is a static ring", async ({ page }) => {
  await openApp(page, { hash: "#registration/formats" });
  const style = () =>
    major(page, 1).evaluate((el) => {
      const cs = getComputedStyle(el, "::before");
      return { name: cs.animationName, duration: cs.animationDuration, shadow: cs.boxShadow };
    });
  const moving = await style();
  expect(moving.name).toBe("dot-build");
  expect(moving.duration).toBe("1.2s");
  await page.emulateMedia({ reducedMotion: "reduce" });
  const still = await style();
  expect(still.name).toBe("none");
  expect(still.shadow).not.toBe("none");
});

test("clicking a smaller dot shows that stage, and the pulse follows", async ({ page }) => {
  await openApp(page, { hash: "#registration/formats" });
  const body = page.locator(".dg-body");
  const minors = page.locator(".dots .minor");
  await expect(minors.nth(0)).toHaveAttribute("aria-label", /part 2 of 3/);
  await minors.nth(1).click();
  await ready(page);
  await expect(body).toHaveAttribute("data-reveal", "2");
  await expect(major(page, 1)).not.toHaveClass(/is-building/);
  await expect(minors.nth(1)).toHaveAttribute("aria-current", "true");
  await expect(page.locator(".dots .minor.is-on")).toHaveCount(2);
  await minors.nth(0).click();
  await ready(page);
  await expect(body).toHaveAttribute("data-reveal", "1");
  await expect(major(page, 1)).toHaveClass(/is-building/);
  await expect(page.locator(".dots .minor.is-on")).toHaveCount(1);
  // The step's own dot goes to its first stage.
  await major(page, 1).click();
  await ready(page);
  await expect(body).toHaveAttribute("data-reveal", "0");
  // A smaller dot of another step goes to that step, at that stage.
  await minors.nth(6).click();
  await ready(page);
  await expect(page.locator(".app")).toHaveAttribute("data-step", "reg-lods");
  await expect(body).toHaveAttribute("data-reveal", "2");
  // They are in the tab order, like the others.
  await minors.nth(0).focus();
  await expect(minors.nth(0)).toBeFocused();
});

test("Skim in the presenter menu: the arrows pass the skim steps, a dot click still reaches them", async ({ page }) => {
  await openApp(page, { hash: "#registration/basin-to-pad", query: "presenter=1" });
  const app = page.locator(".app");
  await expect(app).toHaveAttribute("data-step", "reg-zoom");
  const skimBox = page.getByRole("checkbox", { name: "Skim" });
  await expect(skimBox).not.toBeChecked();
  // Off: the next step is the skim one.
  await page.keyboard.press("Escape");
  await press(page, "ArrowRight");
  await expect(app).toHaveAttribute("data-step", "reg-lods");
  await press(page, "ArrowLeft");
  await expect(app).toHaveAttribute("data-step", "reg-zoom");
  // On: the skim step is passed, in both directions, and the next act starts at its first step that is not skim.
  await page.keyboard.press("Shift+P");
  await skimBox.check();
  await page.keyboard.press("Escape");
  await press(page, "ArrowRight");
  await expect(app).toHaveAttribute("data-step", "ras-file");
  await expect(app).toHaveAttribute("data-act", "raster");
  await press(page, "ArrowLeft");
  await expect(app).toHaveAttribute("data-act", "registration");
  await expect(app).toHaveAttribute("data-step", "reg-zoom");
  // PageDown and PageUp do the same.
  await press(page, "PageDown");
  await expect(app).toHaveAttribute("data-step", "ras-file");
  await press(page, "PageUp");
  await expect(app).toHaveAttribute("data-step", "reg-zoom");
  // The skim step's dots are lighter, and a click on one still goes there.
  const lods = page.locator(".dots .dot-step.is-skim").last();
  expect(await lods.locator(".dot").evaluate((el) => getComputedStyle(el).opacity)).toBe("0.5");
  expect(await major(page, 1).evaluate((el) => getComputedStyle(el).opacity)).toBe("1");
  await lods.locator(".dot").click();
  await ready(page);
  await expect(app).toHaveAttribute("data-step", "reg-lods");
  // The timer paces against the critical path (32:45 to the nearest minute), skim steps left out, whether Skim is on or not.
  await page.keyboard.press("t");
  await expect(page.locator(".timer")).toContainText("of 33 min");
});

for (const theme of THEMES) {
  test(`axe is clean: the footer at every stage of the act with the most stages, and the page while the first diagram builds, ${theme} theme`, async ({ page }) => {
    const wide = widestAct();
    await openApp(page, { theme, hash: topicHash(wide.act) });
    const bad = (r: Awaited<ReturnType<AxeBuilder["analyze"]>>) =>
      r.violations.filter((v) => v.impact === "serious" || v.impact === "critical").map((v) => `${v.id}: ${v.nodes.map((n) => n.target.join(" ")).join(" | ")}`);
    for (let i = 0; i < stopsIn(wide.act); i++) {
      expect(bad(await new AxeBuilder({ page }).include("footer.foot").analyze()), `footer at position ${i}`).toEqual([]);
      // The whole page for the first step, every stage of it (the diagrams of the later steps are checked on their own).
      if (i < 3) expect(bad(await new AxeBuilder({ page }).analyze()), `page at position ${i}`).toEqual([]);
      if (i < stopsIn(wide.act) - 1) await press(page, "ArrowRight");
    }
  });

  test(`the footer is still one row with the recorded-mode popover open, and the popover is whole on the screen, ${theme} theme at 1280x720`, async ({ page }) => {
    const wide = widestAct();
    await page.setViewportSize(VIEWPORTS[0]);
    await openApp(page, { theme, hash: topicHash(wide.act) });
    const row = () =>
      page.evaluate(() => {
        const foot = document.querySelector("footer.foot") as HTMLElement;
        const tops = [...foot.querySelectorAll(":scope > .foot-group")].map((g) => { const r = g.getBoundingClientRect(); return Math.round(r.top + r.height / 2); });
        return { height: Math.round(foot.getBoundingClientRect().height), spread: Math.max(...tops) - Math.min(...tops), scroll: foot.scrollWidth - foot.clientWidth };
      });
    const closed = await row();
    await page.locator(".foot .badge-recorded").click();
    const pop = page.locator(".rec-pop");
    await expect(pop.locator("[data-field=when]")).toBeVisible();
    expect(await row()).toEqual(closed);
    expect(closed.spread).toBeLessThanOrEqual(1);
    const b = (await pop.boundingBox())!;
    expect(b.x).toBeGreaterThanOrEqual(0);
    expect(b.x + b.width).toBeLessThanOrEqual(1280);
    expect(b.y).toBeGreaterThanOrEqual(0);
    // it opens above the label and covers nothing of the footer's row
    expect(b.y + b.height).toBeLessThanOrEqual((await page.locator(".foot .badge-recorded").boundingBox())!.y);
    // nothing in it is cut off
    expect(await pop.evaluate((e) => ({ x: e.scrollWidth - e.clientWidth, y: e.scrollHeight - e.clientHeight }))).toEqual({ x: 0, y: 0 });
  });

  test(`the footer is one row, with no scrollbar, in the act with the most stages, ${theme} theme at 1280x720`, async ({ page }) => {
    const wide = widestAct();
    await page.setViewportSize(VIEWPORTS[0]);
    const idx = steps().filter((s) => s.act === wide.act);
    expect(wide.dots).toBeGreaterThan(idx.length);
    await openApp(page, { theme, hash: topicHash(wide.act) });
    const rows = () =>
      page.evaluate(() => {
        const foot = document.querySelector("footer.foot") as HTMLElement;
        const tops = [...foot.querySelectorAll(":scope > .foot-group")].map((g) => { const r = g.getBoundingClientRect(); return Math.round(r.top + r.height / 2); });
        const dots = [...foot.querySelectorAll(".dots > .dot-step")].map((d) => Math.round(d.getBoundingClientRect().top));
        return { height: Math.round(foot.getBoundingClientRect().height), tops, dots, count: foot.querySelectorAll(".dots button").length, right: Math.round(foot.querySelector(".dots")!.getBoundingClientRect().right), width: window.innerWidth };
      });
    const baseline = (await page.goto(`/?recorded=e2e&timer=1#registration/complex-polygon`).then(() => ready(page)).then(rows)).height;
    // The timer is on, the presenter's usual state, and the tile latency is shown once a map step has read tiles.
    await openApp(page, { theme, hash: topicHash(wide.act), query: "timer=1" });
    // Every step of the act, every stage: the footer keeps its height, its groups stay on one line, and nothing scrolls.
    for (let i = 0; i < stopsIn(wide.act); i++) {
      const r = await rows();
      expect(r.count).toBe(wide.dots);
      expect(Math.max(...r.tops) - Math.min(...r.tops) <= 1, `footer groups centred on one row at position ${i}: ${JSON.stringify(r)}`).toBe(true);
      expect(new Set(r.dots).size).toBe(1);
      expect(r.height).toBe(baseline);
      expect(await overflows(page)).toEqual([]);
      if (i < stopsIn(wide.act) - 1) await press(page, "ArrowRight");
    }
    // The last stage with the tile latency showing too (what a map step adds): still one row.
    await page.evaluate(() => {
      const mid = document.querySelectorAll("footer.foot > .foot-group")[1];
      if (!mid.querySelector(".tile-lat")) {
        const lat = document.createElement("span");
        lat.className = "tile-lat";
        lat.textContent = "p50 1511 ms";
        mid.appendChild(lat);
      }
    });
    const r = await rows();
    expect(Math.max(...r.tops) - Math.min(...r.tops) <= 1, `with the tile latency: ${JSON.stringify(r)}`).toBe(true);
    expect(r.height).toBe(baseline);
  });
}

test("the basemap choice and Skim are still there after a reload", async ({ page }) => {
  await openApp(page, { hash: "#registration/basin-to-pad", query: "presenter=1" });
  await page.keyboard.press("Escape");
  await page.getByLabel("Basemap").selectOption("topo");
  await expect(page.locator(".map-layer")).toHaveAttribute("data-basemap", "topo");
  await page.keyboard.press("Shift+P");
  await page.getByRole("checkbox", { name: "Skim" }).check();
  await page.reload();
  await page.locator(".app").waitFor();
  await ready(page);
  await expect(page.getByLabel("Basemap")).toHaveValue("topo");
  await expect(page.locator(".map-layer")).toHaveAttribute("data-basemap", "topo");
  // The URL still says presenter=1, so the menu opens by itself.
  await expect(page.getByRole("checkbox", { name: "Skim" })).toBeChecked();
  await page.keyboard.press("Escape");
  // And it works: the skim step is passed.
  await press(page, "ArrowRight");
  await expect(page.locator(".app")).toHaveAttribute("data-step", "ras-file");
  // Turning them off is kept too.
  await page.getByLabel("Basemap").selectOption("gray");
  await page.reload();
  await page.locator(".app").waitFor();
  await expect(page.getByLabel("Basemap")).toHaveValue("gray");
});

test("the presenter menu shows the critical path and the full run, and paces the talk against the critical path", async ({ page }) => {
  await openApp(page, { hash: "#architecture/scenario", query: "presenter=1&timer=1" });
  const time = page.getByRole("region", { name: "Time", exact: true });
  await expect(time).toContainText("Critical path 32:45 · full run 39:15");
  await expect(time).toContainText("critical path left 32:45");
  // Moving on spends the step: the scenario is 0:45 and the overview 1:50.
  await page.keyboard.press("Escape");
  // (The scenario is one press; the overview builds in four parts, and the next press leaves it.)
  for (let i = 0; i < 5; i++) await press(page, "ArrowRight");
  await page.keyboard.press("Shift+P");
  await expect(time).toContainText("critical path left 30:10");
  // A skim step in view adds nothing of its own: from reg-types the path left is the same as from the step after it.
  const left = async (hash: string) => {
    await page.evaluate((h) => (window.location.hash = h), hash);
    await expect(page.locator(".app")).toHaveAttribute("data-step", hash === "#registration/spatial-type" ? "reg-types" : "reg-complex");
    if (!(await time.isVisible())) await page.keyboard.press("Shift+P");
    return (await time.textContent())!.match(/critical path left (\d+:\d\d)/)![1];
  };
  await page.keyboard.press("Escape");
  const atSkim = await left("#registration/spatial-type");
  await page.keyboard.press("Escape");
  expect(await left("#registration/complex-polygon")).toBe(atSkim);
});

// The Genie Agent docked in the map: a pill on every step with the map in view and on no other; open on the Genie step; `/` to ask; clear of the caption,
// the legend and the map's switch; an answer drawn with no click; a refused question kept to the dock. Recorded mode, the committed e2e recording.
import AxeBuilder from "@axe-core/playwright";
import { expect, test, type Locator, type Page } from "@playwright/test";
import { hashOf, openApp, press, steps, THEMES, VIEWPORTS } from "./helpers";

const dock = (page: Page) => page.locator(".genie-dock");
const surface = (page: Page) => page.locator(".map-surface").first();
const go = async (page: Page, id: string) => {
  await page.evaluate((h) => (window.location.hash = h), hashOf(id));
  await expect(page.locator(".app")).toHaveAttribute("data-step", id);
};
type R = { x: number; y: number; width: number; height: number };
const overlap = (a: R, b: R) => a.x < b.x + b.width && b.x < a.x + a.width && a.y < b.y + b.height && b.y < a.y + a.height;
/** The box of something that must be on the page: a hidden or missing one fails here, so it can never pass a "clear of it" check by not being there. */
const rect = async (l: Locator): Promise<R> => {
  await expect(l.first()).toBeVisible();
  const b = await l.first().boundingBox();
  if (!b) throw new Error("no box for a visible element");
  return b;
};
const OPEN_MIN = 360;
/** The boxes the dock keeps clear of (GenieDock.tsx OBSTACLES). */
const OBSTACLES = ".stage-map > :not(h1), .stage-panel.over-map .panel-head, .stage-panel.over-map .panel-body, .map-legend > *, .map-controls > *";
const full = (stageWidth: number) => (stageWidth < 1280 ? 560 : 640);

test("the pill is on the steps with the map in view and on no other", async ({ page }) => {
  await openApp(page, { hash: hashOf("reg-zoom"), stepByStep: false });
  await expect(dock(page)).toHaveAttribute("data-state", "min");
  await expect(page.locator(".genie-pill")).toContainText("Ask Genie Agent about this map…");
  for (const id of ["ras-tiles", "ras-terrain", "tel-replay"]) {
    await go(page, id);
    await expect(dock(page)).toHaveAttribute("data-state", "min");
  }
  for (const id of ["architecture-overview", "reg-registry", "agent-wiring"]) {
    await go(page, id);
    await expect(dock(page)).toHaveCount(0);
  }
});

test("off the Genie step the box starts on the map's own top question, not the scale question; typed words stay across a step change", async ({ page }) => {
  await openApp(page, { hash: hashOf("reg-complex"), stepByStep: false });
  await page.keyboard.press("/");
  await expect(dock(page)).toHaveAttribute("data-state", "open");
  const box = page.locator(".genie-dock textarea");
  const q6 = "How many active wells sit on Texas University Lands or New Mexico State Trust land, and how does that compare with federal land?";
  await expect(box).toHaveValue(q6);
  await go(page, "tel-replay");
  await page.keyboard.press("/");
  await expect(box).not.toHaveValue(q6);
  await expect(box).not.toHaveValue("");
  await box.fill("Which wells sit near a pipeline?");
  await go(page, "reg-complex");
  await page.keyboard.press("/");
  await expect(box).toHaveValue("Which wells sit near a pipeline?");
});

test("/ opens the dock with the box in focus; – and × minimize with the question kept; a step change goes back to the step's own default", async ({ page }) => {
  await openApp(page, { hash: hashOf("reg-zoom"), stepByStep: false });
  await page.keyboard.press("/");
  await expect(dock(page)).toHaveAttribute("data-state", "open");
  await expect(page.locator(".genie-dock textarea")).toBeFocused();
  // Escape is the way out of the box: back on the pill, and the clicker's keys walk the talk again.
  await page.keyboard.press("Escape");
  await expect(dock(page)).toHaveAttribute("data-state", "min");
  await expect(page.locator(".genie-pill")).toBeFocused();
  await press(page, "ArrowRight");
  await expect(page.locator(".app")).toHaveAttribute("data-step", /^(?!reg-zoom$).+/);
  await go(page, "reg-zoom");
  await page.keyboard.press("/");
  await expect(dock(page)).toHaveAttribute("data-state", "open");
  await page.locator(".genie-dock textarea").fill("Which wells sit near a pipeline?");
  await page.getByRole("button", { name: "Minimize the Genie Agent" }).click();
  await expect(dock(page)).toHaveAttribute("data-state", "min");
  await page.locator(".genie-pill").click();
  await expect(page.locator(".genie-dock textarea")).toHaveValue("Which wells sit near a pipeline?");
  await page.getByRole("button", { name: "Close the Genie Agent" }).click();
  await expect(dock(page)).toHaveAttribute("data-state", "min");
  await page.locator(".genie-pill").click();
  await page.evaluate(() => (document.activeElement as HTMLElement | null)?.blur());
  await press(page, "ArrowRight");
  await press(page, "ArrowLeft");
  await expect(dock(page)).toHaveAttribute("data-state", "min");
});

test("the Genie step opens the dock under the step's title, and an answer is drawn with no click", async ({ page }) => {
  await openApp(page, { hash: hashOf("agent-genie"), stepByStep: false });
  await expect(dock(page)).toHaveAttribute("data-state", "open");
  await expect(page.locator(".genie-dock .genie-sub")).toHaveText("Ask across every asset class");
  await expect(page.locator(".caption .caption-title")).toBeVisible();
  await page.locator('button[data-question="q12"]').click();
  await expect(page.locator(".agent")).toHaveAttribute("data-state", "done");
  await expect.poll(() => surface(page).getAttribute("data-answer-places")).toBe("10");
  await expect(page.locator("button.agent-view")).toHaveCount(0);
  await expect(page.locator('.map-legend li[data-layer="answer"]')).toContainText("Genie Agent answer");
});

// The answer table in the open dock (a six-column answer, q12): no header and no value is cut at either size. A cell's own text fits its cell, and the cell is
// inside the scroll box's edge, or the box scrolls sideways and its far end brings the cell into view.
const cut = (page: Page) =>
  page.locator(".agent-table").evaluate((table) => {
    const wrap = table.closest(".table-wrap") as HTMLElement;
    const w = wrap.getBoundingClientRect();
    const scrolls = wrap.scrollWidth > wrap.clientWidth + 1 && /auto|scroll/.test(getComputedStyle(wrap).overflowX);
    const reach = scrolls ? wrap.scrollWidth - wrap.clientWidth : 0;
    return {
      columns: table.querySelectorAll("thead th").length,
      scrolls,
      cut: [...table.querySelectorAll("th, td")]
        .filter((c) => {
          const r = c.getBoundingClientRect();
          const inside = r.left >= w.left - 1 && r.right <= w.right + 1;
          const reachable = scrolls && r.right - wrap.scrollLeft - w.left <= wrap.clientWidth + reach + 1;
          return c.scrollWidth > c.clientWidth || !(inside || reachable);
        })
        .map((c) => `${c.tagName} ${(c.textContent ?? "").trim()}`),
    };
  });
for (const vp of VIEWPORTS) {
  test(`the answer table's headers and values are whole at ${vp.width}x${vp.height}, with a long number too`, async ({ page }) => {
    await page.setViewportSize(vp);
    await openApp(page, { hash: hashOf("agent-genie"), stepByStep: false });
    await page.locator('button[data-question="q12"]').click();
    await expect(page.locator(".agent")).toHaveAttribute("data-state", "done");
    const first = await cut(page);
    expect(first.columns).toBeGreaterThanOrEqual(6);
    expect(first.cut).toEqual([]);
    expect(first.scrolls, "the recorded answer fits the dock with no sideways scroll").toBe(false);
    // A long number in the last column: the table may need the scroll box, but the number is not cut.
    await page.locator(".agent-table tbody tr").first().locator("td").last().evaluate((td) => (td.textContent = "1,234,567,890,123.45"));
    const long = await cut(page);
    expect(long.cut).toEqual([]);
  });
}

for (const vp of VIEWPORTS) {
  test(`the pill sits clear of the 3D terrain's switch, right of it, at ${vp.width}x${vp.height}`, async ({ page }) => {
    await page.setViewportSize(vp);
    await openApp(page, { hash: hashOf("ras-terrain"), stepByStep: false });
    await expect(page.locator(".map-controls .map-switch")).toBeVisible();
    await expect(page.locator(".genie-pill")).toBeVisible();
    await expect.poll(async () => overlap(await rect(page.locator(".map-controls .map-switch")), await rect(page.locator(".genie-pill")))).toBe(false);
    const sw = await rect(page.locator(".map-controls .map-switch"));
    const pill = await rect(page.locator(".genie-pill"));
    expect(pill.x).toBeGreaterThanOrEqual(sw.x + sw.width);
  });
}

// The open dock at the width the design names (640, 560 under a 1280 stage) where only the caption and the legend are in its way; narrower, but never under
// OPEN_MIN and clear of the card, where a step's card holds the right of its band.
for (const vp of VIEWPORTS) {
  test(`open at ${vp.width}x${vp.height} on the Genie step the dock has its full width, right of the caption and clear of the legend`, async ({ page }) => {
    await page.setViewportSize(vp);
    await openApp(page, { hash: hashOf("agent-genie"), stepByStep: false });
    await expect(dock(page)).toHaveAttribute("data-state", "open");
    await expect(page.locator(".map-legend .lg-list")).toBeVisible();
    await expect
      .poll(async () => {
        const d = await rect(dock(page));
        return [overlap(d, await rect(page.locator(".caption"))), overlap(d, await rect(page.locator(".map-legend .lg-list"))), overlap(d, await rect(page.locator(".map-legend .lg-head")))];
      })
      .toEqual([false, false, false]);
    const d = await rect(dock(page));
    const cap = await rect(page.locator(".caption"));
    expect(d.width).toBe(full(vp.width));
    expect(d.x).toBeGreaterThanOrEqual(cap.x + cap.width + 16);
  });

  test(`open at ${vp.width}x${vp.height} on a step with a card the dock keeps clear of the caption, the legend and the card`, async ({ page }) => {
    await page.setViewportSize(vp);
    await openApp(page, { hash: hashOf("reg-zoom"), stepByStep: false });
    await page.keyboard.press("/");
    await expect(dock(page)).toHaveAttribute("data-state", "open");
    await expect
      .poll(async () => {
        const d = await rect(dock(page));
        return [overlap(d, await rect(page.locator(".caption"))), overlap(d, await rect(page.locator(".map-legend .lg-list"))), overlap(d, await rect(page.locator(".map-legend .lg-head"))), overlap(d, await rect(page.locator(".complex-card")))];
      })
      .toEqual([false, false, false, false]);
    const d = await rect(dock(page));
    const cap = await rect(page.locator(".caption"));
    expect(d.x).toBeGreaterThanOrEqual(cap.x + cap.width + 16);
    // At 1280 the card leaves 380 (the stretch between the caption and the card); at 1920 there is room for all of it.
    if (vp.width === 1280) {
      expect(d.width).toBe(380);
      expect(d.width).toBeGreaterThanOrEqual(OPEN_MIN);
      expect(d.width).toBeLessThan(full(vp.width));
    } else expect(d.width).toBe(full(vp.width));
  });
}

// The step where the caption and the map's switch together span the band: the open dock is lifted above the switch instead of sitting over them.
for (const vp of VIEWPORTS) {
  test(`open at ${vp.width}x${vp.height} on ras-bands the dock covers neither the caption, the legend nor the map's switch`, async ({ page }) => {
    await page.setViewportSize(vp);
    await openApp(page, { hash: hashOf("ras-bands"), stepByStep: false });
    await page.keyboard.press("/");
    await expect(dock(page)).toHaveAttribute("data-state", "open");
    await expect(page.locator(".map-controls .map-switch")).toBeVisible();
    await expect
      .poll(async () => {
        const d = await rect(dock(page));
        return [
          overlap(d, await rect(page.locator(".caption"))),
          overlap(d, await rect(page.locator(".map-legend .lg-list"))),
          overlap(d, await rect(page.locator(".map-legend .lg-head"))),
          overlap(d, await rect(page.locator(".map-controls .map-switch"))),
        ];
      })
      .toEqual([false, false, false, false]);
  });
}

// Every step with the map in view, the dock open at the 1280x720 a laptop gives: it covers none of the boxes it keeps clear of (GenieDock.tsx OBSTACLES).
test("open at 1280x720 the dock covers nothing it keeps clear of on any step with the map in view", async ({ page }) => {
  test.setTimeout(240_000);
  await page.setViewportSize({ width: 1280, height: 720 });
  await openApp(page, { hash: hashOf("reg-zoom"), stepByStep: false });
  const covered: string[] = [];
  for (const step of steps().filter((st) => st.kind === "map" || st.overMap)) {
    await go(page, step.id);
    await page.keyboard.press("/");
    await expect(dock(page)).toHaveAttribute("data-state", "open");
    // Let the dock measure the boxes the map mounts after the step does (the legend, the switch) before reading where it sits.
    await page.waitForTimeout(400);
    const hits = await page.evaluate((sel) => {
      const d = document.querySelector<HTMLElement>(".genie-dock")!;
      const host = d.closest(".stage-host")!;
      const a = d.getBoundingClientRect();
      return [...host.querySelectorAll<HTMLElement>(sel)]
        .filter((o) => !d.contains(o))
        .map((o) => ({ cls: `${o.tagName.toLowerCase()}.${String(o.className).split(" ")[0]}`, r: o.getBoundingClientRect() }))
        .filter(({ r }) => r.width > 0 && r.height > 0 && a.left < r.right && r.left < a.right && a.top < r.bottom && r.top < a.bottom)
        .map(({ cls }) => cls);
    }, OBSTACLES);
    if (hits.length) covered.push(`${step.id}: ${hits.join(", ")}`);
  }
  expect(covered).toEqual([]);
});

// The swipe of ras-change draws its grip and its years at the middle of the map; the open dock reaches that high, so they move above it.
for (const size of [{ width: 1280, height: 720 }, { width: 1920, height: 1080 }]) {
  test(`on ras-change at ${size.width}x${size.height} the swipe's grip and years are not under the open dock, and are back at the middle when it is minimized`, async ({ page }) => {
    await page.setViewportSize(size);
    await openApp(page, { hash: hashOf("ras-change"), query: "e2e=1" });
    const grip = page.locator(".swipe-grip");
    const years = page.locator(".swipe-year");
    const middle = await rect(grip);
    await page.keyboard.press("/");
    await expect(dock(page)).toHaveAttribute("data-state", "open");
    await page.waitForTimeout(400);
    const d = await rect(dock(page));
    for (const part of [grip, years.first(), years.last()]) expect(overlap(await rect(part), d)).toBe(false);
    await page.getByRole("button", { name: "Minimize the Genie Agent" }).click();
    await expect(dock(page)).toHaveAttribute("data-state", "min");
    const back = await rect(grip);
    expect(Math.abs(back.y - middle.y)).toBeLessThan(2);
  });
}

test("in recorded mode a question the recording lacks, asked from a map step, is refused in the dock: the answer on the map and the history stay, and the talk stays where it is", async ({ page }) => {
  await openApp(page, { hash: hashOf("eng-tiles"), stepByStep: false });
  await page.keyboard.press("/");
  // Two recorded answers first: the map draws the second, and the first is in the history.
  await page.locator('button[data-question="q7"]').click();
  await expect.poll(() => surface(page).getAttribute("data-focus")).toBe("wells:16");
  await page.locator('button[data-question="q3"]').click();
  await expect(page.locator(".agent")).toHaveAttribute("data-state", "done");
  // The pads are a focus on the new ground while the map is close enough to tell them apart (z10), and the answer's own places once the camera has framed all sixty and is farther out.
  await expect.poll(async () => (await surface(page).getAttribute("data-answer-places")) ?? "").toBe("60");
  const mapNow = async () => [(await surface(page).getAttribute("data-answer-places")) ?? "", (await surface(page).getAttribute("data-focus")) ?? ""];
  const before = await mapNow();
  // The chips offer every held answer but the one on show: q7's before, and, once the box shows no answer, q3's too (the history itself is the two, indexes 0 and 1).
  const held = async () => Math.max(-1, ...(await page.locator("button.agent-earlier").evaluateAll((els) => els.map((e) => Number(e.getAttribute("data-history"))))));
  expect(await held()).toBe(1);
  await page.locator(".genie-dock textarea").fill("How many wells did each operator drill in 1987?");
  await page.locator(".genie-dock button.btn-primary").click();
  await expect(page.locator(".genie-dock [role=alert]")).toContainText("Recorded mode: this question was not sent");
  await expect(page.locator(".app")).toHaveAttribute("data-step", "eng-tiles");
  expect(await mapNow()).toEqual(before);
  expect(await held(), "no entry was added to the history").toBe(1);
  await expect(page.locator('button.agent-earlier[data-tip*="1987"]')).toHaveCount(0);
});

test("with the drawer open, / leaves the dock as it is", async ({ page }) => {
  await openApp(page, { hash: hashOf("reg-zoom"), stepByStep: false });
  await page.keyboard.press("u");
  await expect(page.locator("dialog[open]")).toHaveCount(1);
  await page.keyboard.press("/");
  await expect(dock(page)).toHaveAttribute("data-state", "min");
});

test("with the Agent topic cut from the talk, the pill stays on the map steps and / still opens it", async ({ page }) => {
  await openApp(page, { query: "cut=agent", hash: hashOf("reg-zoom"), stepByStep: false });
  await expect(dock(page)).toHaveAttribute("data-state", "min");
  await page.keyboard.press("/");
  await expect(dock(page)).toHaveAttribute("data-state", "open");
});

for (const theme of THEMES) {
  for (const vp of VIEWPORTS) {
    test(`axe: the dock open and minimized, ${theme} theme, ${vp.width}x${vp.height}`, async ({ page }) => {
      await page.setViewportSize(vp);
      await openApp(page, { theme, hash: hashOf("agent-genie"), stepByStep: false });
      await expect(dock(page)).toHaveAttribute("data-state", "open");
      const scan = async () =>
        (await new AxeBuilder({ page }).include(".genie-dock").analyze()).violations
          .filter((v) => v.impact === "serious" || v.impact === "critical")
          .map((v) => `${v.id}: ${v.nodes.slice(0, 3).map((n) => n.target.join(" ")).join(" | ")}`);
      expect(await scan()).toEqual([]);
      await page.getByRole("button", { name: "Minimize the Genie Agent" }).click();
      await expect(dock(page)).toHaveAttribute("data-state", "min");
      expect(await scan()).toEqual([]);
    });
  }
}

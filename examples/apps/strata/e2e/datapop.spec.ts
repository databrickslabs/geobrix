// The "Data in play" popover of the top bar holds everything it says: no cell, row or line sticks out of its box, it never scrolls
// sideways, and it stays inside the window, at both screen sizes and in both themes, for every act.
import { expect, test, type Page } from "@playwright/test";
import { openApp, steps, THEMES, topicHash, VIEWPORTS, watch } from "./helpers";

const ACTS = [...new Set(steps().map((s) => s.act))];

/** What sticks out of the popover (a descendant past its padding box), how wide it is, and where it sits in the window. */
async function measure(page: Page) {
  return page.locator("#data-in-play").evaluate((pop) => {
    const box = pop.getBoundingClientRect();
    const cs = getComputedStyle(pop);
    const inner = { left: box.left + parseFloat(cs.paddingLeft), right: box.right - parseFloat(cs.paddingRight) };
    const out: string[] = [];
    for (const e of pop.querySelectorAll("*")) {
      const b = e.getBoundingClientRect();
      if (b.width > 0 && (b.right > inner.right + 0.5 || b.left < inner.left - 0.5)) out.push(`${e.tagName.toLowerCase()} "${(e.textContent ?? "").slice(0, 24)}" ends at ${Math.round(b.right)} of ${Math.round(inner.right)}`);
    }
    return { out, width: box.width, left: box.left, right: box.right, top: box.top, bottom: box.bottom, scroll: pop.scrollWidth - pop.clientWidth, vw: window.innerWidth, vh: window.innerHeight };
  });
}

for (const vp of VIEWPORTS) {
  for (const theme of THEMES) {
    test(`the Data in play popover of each act fits its box and the window at ${vp.width}x${vp.height}, ${theme}`, async ({ page }) => {
      const w = watch(page);
      await page.setViewportSize(vp);
      for (const act of ACTS) {
        await openApp(page, { theme, hash: topicHash(act) });
        await page.locator(".data-chip").click();
        await expect(page.locator("#data-in-play")).toBeVisible();
        const m = await measure(page);
        expect(m.out, `${act}: nothing sticks out of the box`).toEqual([]);
        expect(m.scroll, `${act}: no sideways scroll`).toBeLessThanOrEqual(0);
        expect(m.width, `${act}: at least 340`).toBeGreaterThanOrEqual(340);
        expect(m.left, `${act}: inside the window, left`).toBeGreaterThanOrEqual(0);
        expect(m.right, `${act}: inside the window, right`).toBeLessThanOrEqual(m.vw);
        expect(m.bottom, `${act}: inside the window, bottom`).toBeLessThanOrEqual(m.vh);
        await page.keyboard.press("Escape");
      }
      expect(w.errors).toEqual([]);
    });
  }
}

test("a long label and a long note wrap inside the popover, which stops growing at its largest width", async ({ page }) => {
  await page.setViewportSize({ width: 1280, height: 720 });
  await openApp(page, { hash: "#architecture/scenario" });
  await page.locator(".data-chip").click();
  await expect(page.locator("#data-in-play")).toBeVisible();
  const before = await measure(page);
  await page.locator("#data-in-play").evaluate((pop) => {
    const th = pop.querySelector("tbody tr th");
    if (th) th.textContent = "A class whose name is a good deal longer than any of the five that the scale tables carry today";
    const p = document.createElement("p");
    p.className = "panel-note";
    p.textContent = "Delta 15.5 GB · Volume 216.4 GB · Lakebase 3.8 GB (14 tables). Also held as copies: 90.9 M rows, 1.4 M tiles. Processed in the scale run, 14 Dec 2026.";
    pop.append(p);
  });
  const m = await measure(page);
  expect(m.out, "nothing sticks out of the box").toEqual([]);
  expect(m.scroll).toBeLessThanOrEqual(0);
  expect(m.width, "the box has a largest width").toBeLessThanOrEqual(560);
  expect(m.right, "still anchored where it was").toBeCloseTo(before.right, 0);
  expect(m.left).toBeGreaterThanOrEqual(0);
  // The class label wrapped onto more than one line; the numbers did not.
  const lines = await page.locator("#data-in-play tbody tr").first().evaluate((tr) => ({ th: tr.querySelector("th")!.getBoundingClientRect().height, td: tr.querySelector("td")!.getBoundingClientRect().height }));
  expect(lines.th).toBeGreaterThan(30);
  const num = await page.locator("#data-in-play tbody td.num").first().evaluate((td) => td.getBoundingClientRect().width);
  expect(num).toBeGreaterThan(40);
});

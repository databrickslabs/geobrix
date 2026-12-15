// What a viewer reads names topics and steps: no "Act" or "Step" in the tabs, the footer or the caption, and no number in a tab.
import { expect, test } from "@playwright/test";
import { hashOf, openApp, steps, topicHash, VIEWPORTS } from "./helpers";

const UNIT = /\bAct\b|\bStep\b/;
const escape = (s: string) => s.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");

for (const act of [...new Set(steps().map((s) => s.act))]) {
  test(`the ${act} topic reads as names`, async ({ page }) => {
    await openApp(page, { hash: topicHash(act), stepByStep: false });
    await expect(page.getByRole("navigation", { name: "Topics" })).toBeVisible();
    const tabs = await page.locator("nav.tabs").innerText();
    expect(tabs).not.toMatch(UNIT);
    expect(tabs).not.toMatch(/\d/);
    expect(await page.locator("footer.foot").innerText()).not.toMatch(UNIT);
    expect(await page.locator(".dg-kicker, .stage .kicker-sm").first().innerText()).not.toMatch(UNIT);
    const first = steps().find((s) => s.act === act)!;
    await expect(page.locator(".foot-step")).toHaveText(new RegExp(`^${escape(first.label)} · 1 of \\d+$`));
  });
}

test("the longest label keeps the footer one row at 1280x720 with the timer on", async ({ page }) => {
  await page.setViewportSize(VIEWPORTS[0]);
  const longest = steps().reduce((a, b) => (b.label.length > a.label.length ? b : a));
  await openApp(page, { hash: hashOf(longest.id), query: "timer=1", stepByStep: false });
  await expect(page.locator(".foot-step")).toContainText(" of ");
  const r = await page.evaluate(() => {
    const foot = document.querySelector("footer.foot") as HTMLElement;
    const mids = [...foot.querySelectorAll(":scope > .foot-group")].map((g) => {
      const b = g.getBoundingClientRect();
      return Math.round(b.top + b.height / 2);
    });
    return { spread: Math.max(...mids) - Math.min(...mids), scroll: foot.scrollWidth - foot.clientWidth };
  });
  expect(r.spread, "the footer's groups on one row").toBeLessThanOrEqual(1);
  expect(r.scroll, "nothing scrolls sideways").toBeLessThanOrEqual(0);
});

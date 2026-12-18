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

// Every step's label shows whole in the footer, and the footer stays one row, in the fullest footer the app has: the recorded chip,
// the fixtures badge, the tile latency and the timer. Step by step adds a small dot per stage, the tightest case at 1280.
for (const viewport of VIEWPORTS)
  for (const stepByStep of [false, true])
    test(`every label shows whole in one footer row at ${viewport.width}x${viewport.height}, step by step ${stepByStep ? "on" : "off"}`, async ({ page }) => {
      test.setTimeout(120_000);
      await page.setViewportSize(viewport);
      await openApp(page, { hash: topicHash(steps()[0].act), query: "timer=1", stepByStep });
      for (const s of steps()) {
        await page.evaluate((h) => (window.location.hash = h), hashOf(s.id));
        await expect(page.locator(".foot-step-name")).toHaveText(s.label);
        const r = await page.evaluate(() => {
          const foot = document.querySelector("footer.foot") as HTMLElement;
          const mid = foot.querySelectorAll(":scope > .foot-group")[1];
          if (!mid.querySelector(".tile-lat")) {
            const lat = document.createElement("span");
            lat.className = "tile-lat";
            lat.textContent = "p50 1511 ms";
            mid.appendChild(lat);
          }
          const name = document.querySelector(".foot-step-name") as HTMLElement;
          const mids = [...foot.querySelectorAll(":scope > .foot-group")].map((g) => {
            const b = g.getBoundingClientRect();
            return Math.round(b.top + b.height / 2);
          });
          const out = { shown: name.clientWidth, needed: name.scrollWidth, spread: Math.max(...mids) - Math.min(...mids), scroll: foot.scrollWidth - foot.clientWidth };
          document.querySelectorAll(".tile-lat").forEach((e) => e.remove());
          return out;
        });
        expect(r.needed, `"${s.label}" is cut: ${r.shown}px of ${r.needed}px`).toBeLessThanOrEqual(r.shown);
        expect(r.spread, `the footer's groups on one row at "${s.label}"`).toBeLessThanOrEqual(1);
        expect(r.scroll, "nothing scrolls sideways").toBeLessThanOrEqual(0);
      }
    });

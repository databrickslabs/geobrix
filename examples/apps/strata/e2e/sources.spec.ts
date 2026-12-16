// The Sources step (Registration, step 1): a tab for each group of datasets and a card for each dataset under the chosen one. The first tab is open, the
// tabs answer the arrow keys while they have the focus (and the page's arrows step the talk everywhere else), the cards fit the stage at 1920 x 1080
// with nothing to scroll, and a card's step links open their steps.
import { expect, test } from "@playwright/test";
import { hashOf, openApp, press, THEMES, watch } from "./helpers";

const tabs = (page: import("@playwright/test").Page) => page.locator('[role="tab"]');
const at = (page: import("@playwright/test").Page) => page.locator(".app");

test("the step opens on its first tab, each tab carries its count, and the counts add up to every source", async ({ page }) => {
  const w = watch(page);
  await openApp(page, { hash: hashOf("reg-sources") });
  await expect(at(page)).toHaveAttribute("data-step", "reg-sources");
  await expect(tabs(page)).toHaveCount(5);
  await expect(tabs(page).first()).toHaveAttribute("aria-selected", "true");
  await expect(tabs(page).first()).toContainText("Land & Ownership");
  const counts = await tabs(page).evaluateAll((els) => els.map((e) => Number(e.querySelector(".src-count")!.textContent)));
  const heading = (await page.locator(".panel-title").textContent()) ?? "";
  expect(heading).toMatch(/^Twenty-five sources/);
  expect(counts.reduce((a, b) => a + b, 0)).toBe(25);
  await expect(page.locator(".src-card")).toHaveCount(counts[0]);
  expect(w.errors).toEqual([]);
});

test("the arrow keys move between the tabs while one has the focus, and step the talk when none has", async ({ page }) => {
  await openApp(page, { hash: hashOf("reg-sources") });
  await tabs(page).first().focus();
  await page.keyboard.press("ArrowRight");
  await expect(tabs(page).nth(1)).toHaveAttribute("aria-selected", "true");
  await expect(tabs(page).nth(1)).toBeFocused();
  await page.keyboard.press("End");
  await expect(tabs(page).nth(4)).toBeFocused();
  await page.keyboard.press("Home");
  await expect(tabs(page).first()).toBeFocused();
  await expect(at(page)).toHaveAttribute("data-step", "reg-sources"); // the tabs took the arrows: the talk did not move
  await page.locator("body").click({ position: { x: 5, y: 300 } });
  await (page.locator(".src-card a.src-ext").first()).blur();
  await press(page, "ArrowRight");
  await expect(at(page)).toHaveAttribute("data-step", "reg-formats");
});

test("a card's step link opens that step", async ({ page }) => {
  await openApp(page, { hash: hashOf("reg-sources") });
  await page.locator('.src-card[data-source="padus_nm"] .src-steps a', { hasText: "Complex polygon" }).click();
  await expect(at(page)).toHaveAttribute("data-step", "reg-complex");
});

test("a card's publisher link opens in a new tab and a card has its tooltip", async ({ page }) => {
  await openApp(page, { hash: hashOf("reg-sources") });
  const link = page.locator(".src-card a.src-ext").first();
  await expect(link).toHaveAttribute("target", "_blank");
  await expect(link).toHaveAttribute("rel", /noopener/);
  await page.locator(".src-card .src-name").first().hover();
  await expect(page.locator("#strata-tip[data-open]")).toContainText("Public domain");
});

for (const theme of THEMES) {
  test(`the cards of every tab fit the stage at 1920x1080 with nothing cut off, ${theme}`, async ({ page }) => {
    await page.setViewportSize({ width: 1920, height: 1080 });
    await openApp(page, { theme, hash: hashOf("reg-sources") });
    const n = await tabs(page).count();
    for (let i = 0; i < n; i++) {
      await tabs(page).nth(i).click();
      const m = await page.evaluate(() => {
        const stage = document.querySelector<HTMLElement>(".stage-panel")!;
        const foot = document.querySelector("footer.foot")!.getBoundingClientRect();
        const last = [...document.querySelectorAll(".src-card")].map((c) => c.getBoundingClientRect().bottom);
        return { stageY: stage.scrollHeight - stage.clientHeight, pastFooter: Math.max(...last) - foot.top, x: document.documentElement.scrollWidth - window.innerWidth };
      });
      expect(m.stageY, `tab ${i}: the stage does not scroll`).toBeLessThanOrEqual(0);
      expect(m.pastFooter, `tab ${i}: the cards end above the footer`).toBeLessThanOrEqual(0);
      expect(m.x, "no sideways scroll").toBeLessThanOrEqual(0);
    }
  });
}

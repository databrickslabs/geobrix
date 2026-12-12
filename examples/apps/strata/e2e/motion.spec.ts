// With reduced motion on, nothing runs: no CSS animation or transition, and the map flies without animating.
import { expect, test, type Page } from "@playwright/test";
import { openApp, positions, press } from "./helpers";

const running = (page: Page) =>
  page.evaluate(() =>
    document
      .getAnimations()
      .filter((a) => a.playState === "running")
      .map((a) => `${(a.effect as KeyframeEffect | null)?.target?.tagName ?? "?"}.${(a.effect as KeyframeEffect | null)?.target instanceof Element ? ((a.effect as KeyframeEffect).target as Element).className : ""} ${a instanceof CSSAnimation ? a.animationName : a instanceof CSSTransition ? `transition:${a.transitionProperty}` : "script"}`),
  );

test.use({ reducedMotion: "reduce" });

test("with reduced motion on, no animation is running on any step", async ({ page }) => {
  await openApp(page);
  await page.waitForTimeout(600);
  expect(await running(page)).toEqual([]);
  // one position of each step, the diagrams' reveals included
  for (const p of positions().slice(1)) {
    await press(page, "ArrowRight");
    await page.waitForTimeout(200);
    expect(await running(page), `${p.act}/${p.id} reveal ${p.reveal}`).toEqual([]);
  }
});

test("the theme switch and the drawer do not animate either", async ({ page }) => {
  await openApp(page, { hash: "#registration/1" });
  await page.getByRole("button", { name: "Switch to light theme" }).click();
  await page.keyboard.press("u");
  await expect(page.locator("dialog.hl-panel")).toBeVisible();
  await page.waitForTimeout(400);
  expect(await running(page)).toEqual([]);
});

test("without the preference the entrance animation exists, so the check above has teeth", async ({ browser }) => {
  const ctx = await browser.newContext({ reducedMotion: "no-preference", baseURL: test.info().project.use.baseURL });
  const page = await ctx.newPage();
  await openApp(page, { hash: "#registration/1" });
  const seen = await page.evaluate(() => document.getAnimations().length);
  expect(seen).toBeGreaterThan(0);
  await ctx.close();
});

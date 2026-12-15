// The notches of the BLM land are the survey grid of the source, not a fault: the Registration zoom step outlines them once and says so.
import { expect, test } from "@playwright/test";
import { hashOf, openApp, watch } from "./helpers";

const callout = (page: import("@playwright/test").Page) => page.locator(".map-callout");

test("the Registration zoom step says the notches are the survey grid, and outlines them once", async ({ page }) => {
  const w = watch(page);
  await openApp(page, { hash: hashOf("reg-zoom"), query: "e2e=1" });
  await expect(callout(page)).toHaveText("BLM land follows the survey grid: each notch is a real half-mile section");
  await expect(page.locator("[data-callout]").first()).toHaveAttribute("data-callout", /half-mile section/);
  // The outline is on the map while the step opens, and gone after the pulses (3.6 s): the words stay.
  const opacity = () => page.evaluate(() => (window as unknown as { __strataMap: { getPaintProperty(l: string, p: string): number } }).__strataMap.getPaintProperty("strata-callout-line", "line-opacity"));
  await expect.poll(opacity, { timeout: 3000 }).toBeGreaterThan(0.5);
  await expect.poll(opacity, { timeout: 8000 }).toBe(0);
  expect(w.errors).toEqual([]);
});

test("no other step carries the callout", async ({ page }) => {
  await openApp(page, { hash: hashOf("reg-complex"), query: "e2e=1" });
  await page.waitForFunction(() => !!(window as unknown as { __strataMap?: unknown }).__strataMap);
  await page.waitForTimeout(800);
  await expect(callout(page)).toHaveCount(0);
});

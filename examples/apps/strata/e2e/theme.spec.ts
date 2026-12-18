import { expect, test } from "@playwright/test";
import { openApp } from "./helpers";

test("the theme toggle persists across a reload and a new step", async ({ page }) => {
  await openApp(page, { theme: "dark" });
  const html = page.locator("html");
  await expect(html).toHaveAttribute("data-theme", "dark");
  await page.getByRole("button", { name: "Switch to light theme" }).click();
  await expect(html).toHaveAttribute("data-theme", "light");
  expect(await page.evaluate(() => window.localStorage.getItem("strata-theme"))).toBe("light");

  // A reload keeps it: the page's init script only sets a theme when none is saved.
  await page.reload();
  await expect(html).toHaveAttribute("data-theme", "light");
  await page.keyboard.press("ArrowRight");
  await expect(html).toHaveAttribute("data-theme", "light");

  await page.getByRole("button", { name: "Switch to dark theme" }).click();
  await expect(html).toHaveAttribute("data-theme", "dark");
  await page.reload();
  await expect(html).toHaveAttribute("data-theme", "dark");
});

test("the map follows the theme", async ({ page }) => {
  await openApp(page, { theme: "dark" });
  const bg = () => page.evaluate(() => getComputedStyle(document.querySelector(".stage-host") as Element).backgroundColor);
  const dark = await bg();
  await page.getByRole("button", { name: "Switch to light theme" }).click();
  await expect.poll(bg).not.toBe(dark);
});

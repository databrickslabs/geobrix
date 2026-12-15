// The scenario step: the first of the talk. It fits the stage at 1280x720 without scrolling, its data line is the scale summary's all row, and each line jumps to its act.
import { expect, test } from "@playwright/test";
import { openApp, watch } from "./helpers";

test("the talk opens on the scenario, and it fits at 1280x720 with nothing scrolling", async ({ page }) => {
  const w = watch(page);
  await page.setViewportSize({ width: 1280, height: 720 });
  await openApp(page, { hash: "#architecture/0" });
  await expect(page.locator(".app")).toHaveAttribute("data-step", "architecture-scenario");
  await expect(page.locator(".scn-row")).toHaveCount(6);
  const m = await page.evaluate(() => {
    const body = document.querySelector(".stage-panel .panel-body") as HTMLElement;
    const last = document.querySelector(".scn-data")!.getBoundingClientRect();
    const foot = document.querySelector("footer.foot")!.getBoundingClientRect();
    return { bodyOverflow: body.scrollHeight - body.clientHeight, lastBottom: last.bottom, footTop: foot.top, docOverflow: document.documentElement.scrollHeight - window.innerHeight };
  });
  expect(m.bodyOverflow).toBeLessThanOrEqual(0);
  expect(m.lastBottom).toBeLessThanOrEqual(m.footTop);
  expect(m.docOverflow).toBeLessThanOrEqual(0);
  expect(w.errors).toEqual([]);
});

test("the data in play is the all row of the scale summary, the same the header chip reads", async ({ page }) => {
  await openApp(page, { hash: "#architecture/0" });
  const chip = page.locator(".data-chip");
  for (const k of ["size", "rows"]) await expect(page.locator(`.scn-data [data-total="${k}"]`)).toHaveText((await chip.locator(`[data-total="${k}"]`).textContent())!);
  await expect(page.locator('.scn-data [data-total="tiles"]')).toContainText("K tiles");
  await expect(page.locator('.scn-data [data-total="pixels"]')).toContainText("B px");
});

test("each line jumps to its act, and the keyboard reaches it", async ({ page }) => {
  await openApp(page, { hash: "#architecture/0" });
  await page.locator('.scn-row[data-act="raster"]').click();
  await expect(page.locator(".app")).toHaveAttribute("data-step", "ras-file");
  await page.evaluate((h) => (window.location.hash = h), "#architecture/0");
  await expect(page.locator(".app")).toHaveAttribute("data-step", "architecture-scenario");
  await page.locator('.scn-row[data-act="telemetry"]').focus();
  await page.keyboard.press("Enter");
  await expect(page.locator(".app")).toHaveAttribute("data-step", "tel-zerobus");
});

test("one more press leaves the scenario for the overview, and Back returns", async ({ page }) => {
  await openApp(page, { hash: "#architecture/0" });
  await page.keyboard.press("ArrowRight");
  await expect(page.locator(".app")).toHaveAttribute("data-step", "architecture-overview");
  await page.keyboard.press("ArrowLeft");
  await expect(page.locator(".app")).toHaveAttribute("data-step", "architecture-scenario");
});

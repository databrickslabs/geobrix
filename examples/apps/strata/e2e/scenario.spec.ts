// The scenario step: the first of the talk. It fits the stage at 1280x720 without scrolling, its data line is the scale summary's all row, and each line jumps to its act.
import { expect, test } from "@playwright/test";
import { openApp, watch } from "./helpers";

test("the talk opens on the scenario, and it fits at 1280x720 with nothing scrolling", async ({ page }) => {
  const w = watch(page);
  await page.setViewportSize({ width: 1280, height: 720 });
  await openApp(page, { hash: "#architecture/scenario" });
  await expect(page.locator(".app")).toHaveAttribute("data-step", "architecture-scenario");
  await expect(page.locator(".scn-row")).toHaveCount(6);
  // The acts are numbered as the tabs read: Architecture is Act 1.
  await expect(page.locator(".stage-panel .panel-head .kicker-sm")).toHaveText("Act 1 · Architecture · step 1");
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
  await openApp(page, { hash: "#architecture/scenario" });
  const chip = page.locator(".data-chip");
  for (const k of ["size", "rows"]) await expect(page.locator(`.scn-data [data-total="${k}"]`)).toHaveText((await chip.locator(`[data-total="${k}"]`).textContent())!);
  await expect(page.locator('.scn-data [data-total="tiles"]')).toContainText("K tiles");
  await expect(page.locator('.scn-data [data-total="pixels"]')).toContainText("B px");
});

test("each line jumps to its act, and the keyboard reaches it", async ({ page }) => {
  await openApp(page, { hash: "#architecture/scenario" });
  await page.locator('.scn-row[data-act="raster"]').click();
  await expect(page.locator(".app")).toHaveAttribute("data-step", "ras-file");
  await page.evaluate((h) => (window.location.hash = h), "#architecture/scenario");
  await expect(page.locator(".app")).toHaveAttribute("data-step", "architecture-scenario");
  await page.locator('.scn-row[data-act="telemetry"]').focus();
  await page.keyboard.press("Enter");
  await expect(page.locator(".app")).toHaveAttribute("data-step", "tel-zerobus");
});

test("one more press leaves the scenario for the overview, and Back returns", async ({ page }) => {
  await openApp(page, { hash: "#architecture/scenario" });
  await page.keyboard.press("ArrowRight");
  await expect(page.locator(".app")).toHaveAttribute("data-step", "architecture-overview");
  await page.keyboard.press("ArrowLeft");
  await expect(page.locator(".app")).toHaveAttribute("data-step", "architecture-scenario");
});

test("on a 1920x1080 stage the block is scaled up and centred: no empty band under the data strip", async ({ page }) => {
  await page.setViewportSize({ width: 1920, height: 1080 });
  await openApp(page, { hash: "#architecture/scenario" });
  await expect(page.locator(".scn-row")).toHaveCount(6);
  const m = await page.evaluate(() => {
    const head = document.querySelector(".stage-panel .panel-head")!.getBoundingClientRect();
    const first = document.querySelector(".scenario")!.getBoundingClientRect();
    const strip = document.querySelector(".scn-data")!.getBoundingClientRect();
    const foot = document.querySelector("footer.foot")!.getBoundingClientRect();
    const rowFont = parseFloat(getComputedStyle(document.querySelector(".scn-text")!).fontSize);
    return { above: first.top - head.bottom, below: foot.top - strip.bottom, rowFont, stripHeight: strip.height };
  });
  // Centred between the heading and the footer, and the type is larger than at 1280 (13 to 15 px there).
  expect(Math.abs(m.above - m.below)).toBeLessThanOrEqual(24);
  expect(m.below).toBeLessThan(120);
  expect(m.rowFont).toBeGreaterThanOrEqual(22);
  expect(m.stripHeight).toBeGreaterThanOrEqual(90);
});

test("the figures count up and finish on exactly the chip's numbers", async ({ page }) => {
  await openApp(page, { hash: "#architecture/scenario" });
  const fig = page.locator('.scn-data [data-total="size"]');
  // While it counts its width is held; at the end the width is let go and the text is the header chip's, to the character.
  await expect(fig).toHaveText(await page.locator('.data-chip [data-total="size"]').innerText());
  await expect.poll(() => fig.evaluate((e) => (e as HTMLElement).style.minWidth)).toBe("");
});

test("under reduced motion the figures are their final text from the first frame", async ({ browser }) => {
  const ctx = await browser.newContext({ reducedMotion: "reduce", viewport: { width: 1280, height: 720 } });
  const page = await ctx.newPage();
  await openApp(page, { hash: "#architecture/scenario" });
  const fig = page.locator('.scn-data [data-total="size"]');
  const chip = await page.locator('.data-chip [data-total="size"]').innerText();
  await expect(fig).toHaveText(chip, { timeout: 2000 });
  // Nothing is held and nothing changes after: it never counted.
  expect(await fig.evaluate((e) => (e as HTMLElement).style.minWidth)).toBe("");
  await page.waitForTimeout(1500);
  await expect(fig).toHaveText(chip);
  await ctx.close();
});

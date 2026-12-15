// The "Data in play" chip belongs to the act, not to the step: every step of an act reads the same chip.
import { expect, test } from "@playwright/test";
import { hashOf, openApp, steps } from "./helpers";

const acts = [...new Set(steps().map((s) => s.act))];

for (const act of acts) {
  test(`every step of the ${act} act shows the same chip`, async ({ page }) => {
    const inAct = steps().filter((s) => s.act === act);
    await openApp(page, { hash: hashOf(inAct[0].id), query: "e2e=1" });
    const chip = page.locator(".data-chip");
    await expect(chip).toHaveAttribute("data-measured", "1");
    const first = (await chip.innerText()).replace(/\s+/g, " ");
    expect(first).toMatch(/\d/);
    for (const s of inAct.slice(1)) {
      await page.evaluate((h) => (window.location.hash = h), hashOf(s.id));
      await expect(page.locator(".app")).toHaveAttribute("data-step", s.id);
      // Let a step's own queries settle: a number that drifts would show by now.
      await page.waitForTimeout(600);
      expect((await chip.innerText()).replace(/\s+/g, " "), `${act}/${s.id}`).toBe(first);
    }
  });
}

// The recording holds scale_summary as the warehouse sends it (`measured_at` is Arrow Timestamp(MICROSECOND), not text): the hover says the day,
// and the tooltip shows the line (it once kept the first three lines and dropped this fourth).
test("the chip's hover says the day the scale run processed the data", async ({ page }) => {
  await openApp(page, { hash: hashOf(steps()[0].id), query: "e2e=1" });
  const chip = page.locator(".data-chip");
  await expect(chip).toHaveAttribute("data-tip", /Processed in the scale run, \d{1,2} [A-Z][a-z]{2} \d{4}/);
  await chip.hover();
  await expect(page.locator("#strata-tip")).toHaveAttribute("data-open", "1");
  await expect(page.locator("#strata-tip .tip-value").last()).toHaveText(/^Processed in the scale run, \d{1,2} [A-Z][a-z]{2} \d{4}$/);
});

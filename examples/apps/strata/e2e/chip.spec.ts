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

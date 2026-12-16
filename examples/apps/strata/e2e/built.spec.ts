// "Build diagrams step by step": by default a diagram opens fully built (no small dots, no "reveal N of M") and the arrow goes on to the next step; the switch in the
// header's "more" menu turns the stage-by-stage build back on, is kept through Clear cache, and is a real switch.
import AxeBuilder from "@axe-core/playwright";
import { expect, test, type Page } from "@playwright/test";
import { hashOf, openApp, press, steps, THEMES } from "./helpers";

const KEY = "strata-step-by-step";
const trigger = (page: Page) => page.getByRole("button", { name: "More actions" });
const switchOf = (page: Page) => page.getByRole("switch", { name: /Build diagrams step by step/ });
const stored = (page: Page) => page.evaluate((k) => window.localStorage.getItem(k), KEY);

/** The architecture steps that build in more than one stage, with the step after each in the script. */
const building = () => {
  const all = steps();
  return all.map((s, i) => ({ ...s, next: all[i + 1], prev: all[i - 1] })).filter((s) => s.kind === "architecture" && s.reveals > 1);
};

test("every step that builds in stages opens fully built: the last stage, no small dots, no part counter", async ({ page }) => {
  expect(building().length).toBeGreaterThanOrEqual(10);
  await openApp(page, { stepByStep: false, hash: "#architecture/scenario" });
  for (const s of building()) {
    await page.evaluate((h) => (window.location.hash = h), hashOf(s.id));
    await expect(page.locator(".app")).toHaveAttribute("data-step", s.id);
    await expect(page.locator(".dg-body"), `${s.id} opens at its last stage`).toHaveAttribute("data-reveal", String(s.reveals - 1));
    await expect(page.locator(".dots .minor"), `${s.id}: no small dots`).toHaveCount(0);
    await expect(page.locator(".dg-progress"), `${s.id}: no part counter`).toHaveCount(0);
    await expect(page.locator(".dots .dot.is-building"), `${s.id}: nothing builds`).toHaveCount(0);
    await expect(page.locator(".dots .dot").nth(0)).not.toHaveAttribute("aria-label", /builds in/);
  }
});

for (const id of ["architecture-overview", "reg-formats", "reg-types", "eng-app"]) {
  test(`${id}: one right arrow goes to the next step, and Back shows this one built`, async ({ page }) => {
    const s = building().find((x) => x.id === id)!;
    await openApp(page, { stepByStep: false, hash: hashOf(id) });
    const app = page.locator(".app");
    const body = page.locator(".dg-body");
    await expect(body).toHaveAttribute("data-reveal", String(s.reveals - 1));
    await press(page, "ArrowRight");
    await expect(app).toHaveAttribute("data-step", s.next.id);
    await press(page, "ArrowLeft");
    await expect(app).toHaveAttribute("data-step", id);
    await expect(body).toHaveAttribute("data-reveal", String(s.reveals - 1));
    // Back from it leaves it at once, to the step before.
    await press(page, "ArrowLeft");
    await expect(app).toHaveAttribute("data-step", s.prev.id);
  });
}

test("the switch is in the more menu beside Clear cache, off by default, and is a real switch", async ({ page }) => {
  await openApp(page, { stepByStep: false, hash: hashOf("reg-formats") });
  await trigger(page).click();
  const sw = switchOf(page);
  await expect(sw).toBeVisible();
  await expect(sw).toHaveAttribute("aria-checked", "false");
  await expect(page.getByRole("button", { name: /^Clear cache/ })).toBeVisible();
  // The page writes the choice as it finds it (off).
  expect(await stored(page)).toBe("0");
  // The keyboard reaches it: Tab from the menu's button, Space flips it.
  await sw.focus();
  await page.keyboard.press("Space");
  await expect(sw).toHaveAttribute("aria-checked", "true");
});

test("turning it on brings the dots and the stepping back; turning it off builds the step in view", async ({ page }) => {
  await openApp(page, { stepByStep: false, hash: hashOf("reg-formats") });
  const body = page.locator(".dg-body");
  await expect(page.locator(".dots .minor")).toHaveCount(0);
  await trigger(page).click();
  await switchOf(page).click();
  await expect(switchOf(page)).toHaveAttribute("aria-checked", "true");
  expect(await stored(page)).toBe("1");
  // On at a built step: its small dots are back (all on), and Back steps down through the stages as before.
  const minors = building().find((s) => s.id === "reg-formats")!.reveals - 1;
  await expect(page.locator(".dots .minor.is-on")).toHaveCount(minors);
  await expect(page.locator(".dg-progress")).toContainText(`reveal ${minors + 1} of ${minors + 1}`);
  await page.keyboard.press("Escape");
  await press(page, "ArrowLeft");
  await expect(body).toHaveAttribute("data-reveal", String(minors - 1));
  await press(page, "ArrowRight");
  await expect(body).toHaveAttribute("data-reveal", String(minors));
  // The step's own dot (the step in view) goes to its first stage, and the arrow builds from there.
  await page.locator('.dots .dot[aria-current="step"]').click();
  await expect(body).toHaveAttribute("data-reveal", "0");
  await press(page, "ArrowRight");
  await expect(body).toHaveAttribute("data-reveal", "1");
  // Off again: the step in view is finished, and the dots go.
  await trigger(page).click();
  await switchOf(page).click();
  await expect(switchOf(page)).toHaveAttribute("aria-checked", "false");
  expect(await stored(page)).toBe("0");
  await expect(body).toHaveAttribute("data-reveal", String(minors));
  await expect(page.locator(".dots .minor")).toHaveCount(0);
  await expect(page.locator(".dg-progress")).toHaveCount(0);
});

test("the choice is kept through a reload and through Clear cache", async ({ page }) => {
  await openApp(page, { stepByStep: false, hash: hashOf("reg-formats") });
  await trigger(page).click();
  await switchOf(page).click();
  await expect(switchOf(page)).toHaveAttribute("aria-checked", "true");
  await page.reload();
  await page.locator(".app").waitFor();
  await trigger(page).click();
  await expect(switchOf(page)).toHaveAttribute("aria-checked", "true");
  // Clear cache keeps it.
  await page.getByRole("button", { name: /^Clear cache/ }).click();
  await page.getByRole("alertdialog").getByRole("button", { name: "Clear cache" }).click();
  await expect(page.locator(".cache-toast")).toContainText("Cache cleared.");
  expect(await stored(page)).toBe("1");
  await trigger(page).click();
  await expect(switchOf(page)).toHaveAttribute("aria-checked", "true");
});

for (const theme of THEMES) {
  test(`axe: the more menu with the switch, off and on, ${theme} theme`, async ({ page }) => {
    await openApp(page, { stepByStep: false, theme, hash: hashOf("reg-formats") });
    await trigger(page).click();
    for (const checked of ["false", "true"]) {
      await expect(switchOf(page)).toHaveAttribute("aria-checked", checked);
      const results = await new AxeBuilder({ page }).analyze();
      const bad = results.violations.filter((v) => v.impact === "serious" || v.impact === "critical");
      expect(bad.map((v) => `${v.id} (${v.impact}): ${v.nodes.slice(0, 3).map((n) => n.target.join(" ")).join(" | ")}`), `switch ${checked}`).toEqual([]);
      if (checked === "false") await switchOf(page).click();
    }
  });
}

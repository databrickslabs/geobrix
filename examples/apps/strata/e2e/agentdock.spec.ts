// The Genie Agent docked in the map: a pill on every step with the map in view and on no other; open on the Genie step; `/` to ask; clear of the caption,
// the legend and the map's switch; an answer drawn with no click; a refused question kept to the dock. Recorded mode, the committed e2e recording.
import AxeBuilder from "@axe-core/playwright";
import { expect, test, type Page } from "@playwright/test";
import { hashOf, openApp, press, THEMES, VIEWPORTS } from "./helpers";

const dock = (page: Page) => page.locator(".genie-dock");
const surface = (page: Page) => page.locator(".map-surface").first();
const go = async (page: Page, id: string) => {
  await page.evaluate((h) => (window.location.hash = h), hashOf(id));
  await expect(page.locator(".app")).toHaveAttribute("data-step", id);
};
type R = { x: number; y: number; width: number; height: number };
const overlap = (a: R | null, b: R | null) => !!a && !!b && a.x < b.x + b.width && b.x < a.x + a.width && a.y < b.y + b.height && b.y < a.y + a.height;

test("the pill is on the steps with the map in view and on no other", async ({ page }) => {
  await openApp(page, { hash: hashOf("reg-zoom"), stepByStep: false });
  await expect(dock(page)).toHaveAttribute("data-state", "min");
  await expect(page.locator(".genie-pill")).toContainText("Ask Genie Agent about this map…");
  for (const id of ["ras-tiles", "ras-terrain", "tel-replay"]) {
    await go(page, id);
    await expect(dock(page)).toHaveAttribute("data-state", "min");
  }
  for (const id of ["architecture-overview", "reg-registry", "agent-wiring"]) {
    await go(page, id);
    await expect(dock(page)).toHaveCount(0);
  }
});

test("/ opens the dock with the box in focus; – and × minimize with the question kept; a step change goes back to the step's own default", async ({ page }) => {
  await openApp(page, { hash: hashOf("reg-zoom"), stepByStep: false });
  await page.keyboard.press("/");
  await expect(dock(page)).toHaveAttribute("data-state", "open");
  await expect(page.locator(".genie-dock textarea")).toBeFocused();
  await page.locator(".genie-dock textarea").fill("Which wells sit near a pipeline?");
  await page.getByRole("button", { name: "Minimize the Genie Agent" }).click();
  await expect(dock(page)).toHaveAttribute("data-state", "min");
  await page.locator(".genie-pill").click();
  await expect(page.locator(".genie-dock textarea")).toHaveValue("Which wells sit near a pipeline?");
  await page.getByRole("button", { name: "Close the Genie Agent" }).click();
  await expect(dock(page)).toHaveAttribute("data-state", "min");
  await page.locator(".genie-pill").click();
  await page.evaluate(() => (document.activeElement as HTMLElement | null)?.blur());
  await press(page, "ArrowRight");
  await press(page, "ArrowLeft");
  await expect(dock(page)).toHaveAttribute("data-state", "min");
});

test("the Genie step opens the dock under the step's title, and an answer is drawn with no click", async ({ page }) => {
  await openApp(page, { hash: hashOf("agent-genie"), stepByStep: false });
  await expect(dock(page)).toHaveAttribute("data-state", "open");
  await expect(page.locator(".genie-dock .genie-sub")).toHaveText("Ask across every asset class");
  await expect(page.locator(".caption .caption-title")).toBeVisible();
  await page.locator('button[data-question="q12"]').click();
  await expect(page.locator(".agent")).toHaveAttribute("data-state", "done");
  await expect.poll(() => surface(page).getAttribute("data-answer-places")).toBe("10");
  await expect(page.locator("button.agent-view")).toHaveCount(0);
  await expect(page.locator('.map-legend li[data-layer="answer"]')).toContainText("Genie Agent answer");
});

for (const vp of VIEWPORTS) {
  test(`the pill sits clear of the 3D terrain's switch, right of it, at ${vp.width}x${vp.height}`, async ({ page }) => {
    await page.setViewportSize(vp);
    await openApp(page, { hash: hashOf("ras-terrain"), stepByStep: false });
    await expect(page.locator(".map-controls .map-switch")).toBeVisible();
    await expect.poll(async () => overlap(await page.locator(".map-controls .map-switch").boundingBox(), await page.locator(".genie-pill").boundingBox())).toBe(false);
    const sw = (await page.locator(".map-controls .map-switch").boundingBox())!;
    const pill = (await page.locator(".genie-pill").boundingBox())!;
    expect(pill.x).toBeGreaterThanOrEqual(sw.x + sw.width);
  });
}

test("open at 1280x720 the dock covers neither the caption nor the legend", async ({ page }) => {
  await page.setViewportSize({ width: 1280, height: 720 });
  for (const id of ["agent-genie", "reg-zoom"]) {
    await openApp(page, { hash: hashOf(id), stepByStep: false });
    if (id !== "agent-genie") await page.keyboard.press("/");
    await expect(dock(page)).toHaveAttribute("data-state", "open");
    await expect(page.locator(".map-legend .lg-list")).toBeVisible();
    await expect
      .poll(async () => {
        const d = await dock(page).boundingBox();
        return [overlap(d, await page.locator(".caption").boundingBox()), overlap(d, await page.locator(".map-legend .lg-list").boundingBox()), overlap(d, await page.locator(".map-legend .lg-head").boundingBox())];
      })
      .toEqual([false, false, false]);
    // The Genie step has the room of the bottom band; reg-zoom's card holds the right of it, so the dock takes the stretch between the caption and the card (never under 360).
    expect((await dock(page).boundingBox())!.width).toBeGreaterThanOrEqual(id === "agent-genie" ? 560 : 360);
    if (id === "reg-zoom") expect(overlap(await dock(page).boundingBox(), await page.locator(".complex-card").boundingBox())).toBe(false);
  }
});

test("in recorded mode a question the recording lacks, asked from a map step, is refused in the dock, and the talk stays where it is", async ({ page }) => {
  await openApp(page, { hash: hashOf("reg-zoom"), stepByStep: false });
  await page.keyboard.press("/");
  await page.locator(".genie-dock textarea").fill("How many wells did each operator drill in 1987?");
  await page.locator(".genie-dock button.btn-primary").click();
  await expect(page.locator(".genie-dock [role=alert]")).toContainText("Recorded mode: this question was not sent");
  await expect(page.locator(".app")).toHaveAttribute("data-step", "reg-zoom");
  expect((await surface(page).getAttribute("data-answer-places")) ?? "").toBe("");
});

test("with the drawer open, / leaves the dock as it is", async ({ page }) => {
  await openApp(page, { hash: hashOf("reg-zoom"), stepByStep: false });
  await page.keyboard.press("u");
  await expect(page.locator("dialog[open]")).toHaveCount(1);
  await page.keyboard.press("/");
  await expect(dock(page)).toHaveAttribute("data-state", "min");
});

test("with the Agent topic cut from the talk, the pill stays on the map steps and / still opens it", async ({ page }) => {
  await openApp(page, { query: "cut=agent", hash: hashOf("reg-zoom"), stepByStep: false });
  await expect(dock(page)).toHaveAttribute("data-state", "min");
  await page.keyboard.press("/");
  await expect(dock(page)).toHaveAttribute("data-state", "open");
});

for (const theme of THEMES) {
  for (const vp of VIEWPORTS) {
    test(`axe: the dock open and minimized, ${theme} theme, ${vp.width}x${vp.height}`, async ({ page }) => {
      await page.setViewportSize(vp);
      await openApp(page, { theme, hash: hashOf("agent-genie"), stepByStep: false });
      await expect(dock(page)).toHaveAttribute("data-state", "open");
      const scan = async () =>
        (await new AxeBuilder({ page }).include(".genie-dock").analyze()).violations
          .filter((v) => v.impact === "serious" || v.impact === "critical")
          .map((v) => `${v.id}: ${v.nodes.slice(0, 3).map((n) => n.target.join(" ")).join(" | ")}`);
      expect(await scan()).toEqual([]);
      await page.getByRole("button", { name: "Minimize the Genie Agent" }).click();
      await expect(dock(page)).toHaveAttribute("data-state", "min");
      expect(await scan()).toEqual([]);
    });
  }
}

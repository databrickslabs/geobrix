// The Genie Agent's answer on the map, from the committed recording: drawn as it comes with no request beyond the question; a focus on a layer the step draws
// and the temporary layer where it does not; the legend's switch, Clear and ×; a theme switch keeps the focus.
import { expect, test, type Page } from "@playwright/test";
import { hashOf, openApp, watch } from "./helpers";

const surface = (page: Page) => page.locator(".map-surface").first();
const attr = async (page: Page, name: string) => (await surface(page).getAttribute(name)) ?? "";
const go = async (page: Page, id: string) => {
  await page.evaluate((h) => (window.location.hash = h), hashOf(id));
  await expect(page.locator(".app")).toHaveAttribute("data-step", id);
};
/** Every call the page makes to the app server from now on, as "METHOD /path". */
function calls(page: Page): string[] {
  const out: string[] = [];
  page.on("request", (r) => {
    const u = new URL(r.url());
    if (u.pathname.startsWith("/api/") && !u.pathname.startsWith("/api/rehearse/")) out.push(`${r.method()} ${u.pathname}`);
  });
  return out;
}

test("an answer that carries ids only (the new pads) is drawn on the Genie step from the bundled lookup, with no request beyond the question", async ({ page }) => {
  const w = watch(page);
  await openApp(page, { hash: hashOf("agent-genie"), stepByStep: false });
  await page.waitForTimeout(800);
  const seen = calls(page);
  await page.locator('button[data-question="q3"]').click();
  await expect(page.locator(".agent-table tbody tr")).toHaveCount(60);
  await expect(page.locator(".agent-result .panel-note").first()).toHaveText("First 60 rows of 392");
  await expect.poll(() => attr(page, "data-answer-places")).toBe("60");
  await expect(page.locator(".agent-places")).toContainText("Genie sent only part of the rows");
  const entry = page.locator('.map-legend li[data-layer="answer"]');
  await expect(entry).toContainText("Genie Agent answer");
  await expect(entry).toContainText("A place the answer names");
  await expect(page.locator('.map-legend .lg-group[data-role="agent"]')).toHaveText("Genie Agent");
  // Apart from the question, the page read only the ground of the Genie step's own map (the relief's tiles): the places themselves need no query.
  expect(seen.filter((c) => !c.startsWith("GET /api/pmtiles/"))).toEqual(["POST /api/genie/default/messages"]);
  expect(w.errors, "console errors").toEqual([]);
});

test("the temporary layer's switch hides it, and its × takes it off the map while the dock keeps the answer", async ({ page }) => {
  await openApp(page, { hash: hashOf("agent-genie"), stepByStep: false });
  await page.locator('button[data-question="q12"]').click();
  await expect.poll(() => attr(page, "data-answer-places")).toBe("10");
  const entry = page.locator('.map-legend li[data-layer="answer"]');
  await entry.locator("button.lg-toggle").click();
  await expect.poll(() => attr(page, "data-hidden-parts")).toContain("deck:answer");
  await entry.locator("button.lg-toggle").click();
  await entry.locator("button.lg-close").click();
  await expect.poll(() => attr(page, "data-answer-places")).toBe("");
  await expect(page.locator(".agent-table tbody tr").first()).toBeVisible();
  await expect(page.locator(".agent-places")).toHaveText("Not on the map now.");
});

test("a wells answer focuses the wells of a step that draws them, falls back to a layer of its own where they are off or not drawn, and comes back", async ({ page }) => {
  const w = watch(page);
  await openApp(page, { hash: hashOf("reg-zoom"), stepByStep: false });
  const seen = calls(page);
  await page.keyboard.press("/");
  await page.locator('button[data-question="q7"]').click();
  await expect(page.locator(".agent")).toHaveAttribute("data-state", "done");
  await expect.poll(() => attr(page, "data-focus")).toBe("wells:16");
  expect(await attr(page, "data-answer-places")).toBe("");
  const wells = page.locator('.map-legend li[data-layer="wells"]');
  await expect(wells.locator(".lg-focus")).toContainText("focused by Genie Agent (16 of 16)");
  await expect(page.locator(".agent-places")).toHaveText("Focused on the map: Wells, 16 of 16 rows.");
  // A theme switch makes the layers again; the focus is drawn again over them.
  await page.getByRole("button", { name: "Switch to light theme" }).click();
  await expect.poll(() => attr(page, "data-focus")).toBe("wells:16");
  // The legend switches the wells off: the same rows are drawn as the temporary layer, and come back as the focus.
  await wells.locator("button.lg-toggle").click();
  await expect.poll(() => attr(page, "data-answer-places")).toBe("16");
  expect(await attr(page, "data-focus")).toBe("");
  await wells.locator("button.lg-toggle").click();
  await expect.poll(() => attr(page, "data-focus")).toBe("wells:16");
  // A step that does not draw the wells shows the temporary layer; back on the wells, the focus again.
  await go(page, "tel-replay");
  await expect.poll(() => attr(page, "data-answer-places")).toBe("16");
  await go(page, "reg-zoom");
  await expect.poll(() => attr(page, "data-focus")).toBe("wells:16");
  await wells.locator("button.lg-clear").click();
  await expect.poll(() => attr(page, "data-focus")).toBe("");
  expect(seen.filter((c) => c === "POST /api/genie/default/messages")).toHaveLength(1);
  expect(w.errors, "console errors").toEqual([]);
});

test("an earlier question is shown again from the dock, with no second question", async ({ page }) => {
  await openApp(page, { hash: hashOf("agent-genie"), stepByStep: false });
  const seen = calls(page);
  await page.locator('button[data-question="q12"]').click();
  await expect.poll(() => attr(page, "data-answer-places")).toBe("10");
  await page.locator('button[data-question="q3"]').click();
  await expect.poll(() => attr(page, "data-answer-places")).toBe("60");
  await page.locator("button.agent-earlier").first().click();
  await expect.poll(() => attr(page, "data-answer-places")).toBe("10");
  expect(seen.filter((c) => c === "POST /api/genie/default/messages")).toHaveLength(2);
});

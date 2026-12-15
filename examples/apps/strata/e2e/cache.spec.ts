// "Clear cache": the ⋯ menu in the header. The app runs in recorded mode here, so the call also shows that recorded mode lets the clear through.
import AxeBuilder from "@axe-core/playwright";
import { expect, test, type Page } from "@playwright/test";
import { openApp, THEMES } from "./helpers";

const CLEAR = "/api/admin/cache/clear";
const trigger = (page: Page) => page.getByRole("button", { name: "More actions" });

/** The URLs of the archive and tile requests the page makes, in order. */
function watchTiles(page: Page): string[] {
  const urls: string[] = [];
  page.on("request", (r) => {
    if (/\/api\/(pmtiles|tiles)\//.test(r.url())) urls.push(r.url());
  });
  return urls;
}

async function clearViaMenu(page: Page): Promise<void> {
  await trigger(page).click();
  await page.getByRole("button", { name: /^Clear cache/ }).click();
  await expect(page.getByRole("alertdialog", { name: "Clear the app cache?" })).toBeVisible();
  await page.getByRole("alertdialog").getByRole("button", { name: "Clear cache" }).click();
}

test("click, confirm, toast: the server is told, and the map asks for its tiles again under a new epoch", async ({ page }) => {
  const tiles = watchTiles(page);
  await openApp(page, { hash: "#registration/complex-polygon" });
  await page.locator('.map-layer[data-map-ready="1"]').waitFor({ state: "attached" });
  await expect.poll(() => tiles.length).toBeGreaterThan(0);
  expect(tiles.every((u) => !u.includes("ce="))).toBe(true);
  // What the page keeps of its own, and what it must keep.
  await page.evaluate(() => {
    window.localStorage.setItem("strata-legend", "collapsed");
    window.localStorage.setItem("strata-skim", "1");
    window.localStorage.setItem("not-strata", "mine");
  });
  const theme = await page.evaluate(() => window.localStorage.getItem("strata-theme"));

  const call = page.waitForResponse((r) => r.url().endsWith(CLEAR) && r.request().method() === "POST");
  const before = tiles.length;
  await clearViaMenu(page);
  const res = await call;
  expect(res.status()).toBe(200);
  // recorded mode: the page sent the recorded header, and the server let it through live
  expect(res.request().headers()["x-strata-recorded"]).toBe("1");
  const body = (await res.json()) as { ok: boolean; total: number; caches: { name: string }[] };
  expect(body.ok).toBe(true);
  expect(body.caches.map((c) => c.name)).toEqual(expect.arrayContaining(["tiles.volume", "pmtiles.range-cache", "rehearse.recorders"]));

  const toast = page.locator(".cache-toast");
  await expect(toast).toBeVisible();
  await expect(toast).toContainText("Cache cleared.");
  await expect(toast).toContainText("Server:");
  await expect(toast).toContainText("This browser:");
  await expect(page.getByRole("alertdialog")).toHaveCount(0);

  // The epoch is kept, and a tile or archive URL asked for after the clear carries it.
  const epoch = await page.evaluate(() => window.localStorage.getItem("strata-cache-epoch"));
  expect(epoch).toMatch(/^[a-z0-9]+$/);
  await expect.poll(() => tiles.slice(before).some((u) => u.includes("/api/pmtiles/") && u.includes(`ce=${epoch}`)), { message: tiles.slice(before).join("\n") }).toBe(true);

  // The app's own keys are gone; the theme, the presenter's settings and what is not the app's stay.
  expect(await page.evaluate(() => window.localStorage.getItem("strata-legend"))).toBeNull();
  expect(await page.evaluate(() => window.localStorage.getItem("strata-skim"))).toBe("1");
  expect(await page.evaluate(() => window.localStorage.getItem("strata-theme"))).toBe(theme);
  expect(await page.evaluate(() => window.localStorage.getItem("not-strata"))).toBe("mine");
  // And the map still draws.
  await expect(page.locator(".app")).toHaveAttribute("data-step", "reg-complex");
});

test("a second clear changes the epoch again, and a reload keeps asking under it", async ({ page }) => {
  const tiles = watchTiles(page);
  await openApp(page, { hash: "#registration/complex-polygon" });
  await clearViaMenu(page);
  await expect(page.locator(".cache-toast")).toBeVisible();
  const first = await page.evaluate(() => window.localStorage.getItem("strata-cache-epoch"));
  await page.locator(".cache-toast .hl-close").click();
  await clearViaMenu(page);
  await expect(page.locator(".cache-toast")).toBeVisible();
  const second = await page.evaluate(() => window.localStorage.getItem("strata-cache-epoch"));
  expect(second).not.toBe(first);
  tiles.length = 0;
  await page.reload();
  await page.locator(".app").waitFor();
  await expect.poll(() => tiles.some((u) => u.includes(`ce=${second}`))).toBe(true);
  expect(tiles.some((u) => u.includes(`ce=${first}`))).toBe(false);
});

test("the keyboard does all of it: the arrows stay the presenter's, Escape backs out, the focus comes back", async ({ page }) => {
  await openApp(page, { hash: "#registration/complex-polygon" });
  await trigger(page).focus();
  await page.keyboard.press("Enter");
  await expect(trigger(page)).toHaveAttribute("aria-expanded", "true");
  await page.keyboard.press("Escape");
  await expect(trigger(page)).toHaveAttribute("aria-expanded", "false");
  await expect(trigger(page)).toBeFocused();
  await page.keyboard.press("Enter");
  await page.getByRole("button", { name: /^Clear cache/ }).focus();
  await page.keyboard.press("Enter");
  const dialog = page.getByRole("alertdialog");
  await expect(dialog).toBeVisible();
  await expect(dialog.getByRole("button", { name: "Cancel" })).toBeFocused();
  // The arrow keys do not step the talk while the dialog is up.
  const step = await page.locator(".app").getAttribute("data-step");
  await page.keyboard.press("ArrowRight");
  await page.keyboard.press("Tab");
  await expect(dialog.getByRole("button", { name: "Clear cache" })).toBeFocused();
  await page.keyboard.press("Tab");
  await expect(dialog.getByRole("button", { name: "Cancel" })).toBeFocused();
  expect(await page.locator(".app").getAttribute("data-step")).toBe(step);
  await page.keyboard.press("Escape");
  await expect(dialog).toHaveCount(0);
  await expect(trigger(page)).toBeFocused();
  // Nothing was cleared by backing out.
  expect(await page.evaluate(() => window.localStorage.getItem("strata-cache-epoch"))).toBeNull();
  // Now confirm with the keyboard.
  await page.keyboard.press("Enter");
  await page.getByRole("button", { name: /^Clear cache/ }).focus();
  await page.keyboard.press("Enter");
  await page.getByRole("alertdialog").getByRole("button", { name: "Clear cache" }).focus();
  await page.keyboard.press("Enter");
  await expect(page.locator(".cache-toast")).toContainText("Cache cleared.");
});

for (const theme of THEMES) {
  test(`axe: the ⋯ menu open, the confirm and the toast, ${theme} theme`, async ({ page }) => {
    await openApp(page, { theme, hash: "#registration/complex-polygon" });
    const serious = async () => (await new AxeBuilder({ page }).analyze()).violations.filter((v) => v.impact === "serious" || v.impact === "critical").map((v) => `${v.id}: ${v.nodes.slice(0, 2).map((n) => n.target.join(" ")).join(" | ")}`);
    expect(await serious()).toEqual([]);
    await trigger(page).click();
    await expect(page.locator(".cache-panel")).toBeVisible();
    expect(await serious()).toEqual([]);
    await page.getByRole("button", { name: /^Clear cache/ }).click();
    await expect(page.getByRole("alertdialog")).toBeVisible();
    expect(await serious()).toEqual([]);
    await page.getByRole("alertdialog").getByRole("button", { name: "Clear cache" }).click();
    await expect(page.locator(".cache-toast")).toBeVisible();
    // the toast has slid in
    await page.evaluate(() => Promise.all(document.getAnimations().map((a) => a.finished.catch(() => undefined))));
    expect(await serious()).toEqual([]);
  });
}

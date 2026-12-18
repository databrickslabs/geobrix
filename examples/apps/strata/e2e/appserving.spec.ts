// How the app serves the map: the step builds in four parts by key and by its footer dots, in recorded mode, and asks the server for nothing of its own.
import { expect, test } from "@playwright/test";
import { hashOf, openApp, press, ready } from "./helpers";

const PARTS = ["App server", "GET /api/pmtiles/<tileset>.pmtiles", "GET /api/tiles/:source/:tileset/:z/:x/:y", "One statement per tileset"];

test("the serving step builds part by part with the arrows and the dots, recorded, with no call of its own", async ({ page }) => {
  // In from the serving schema before it: every /api request after the page is ready is the step's own.
  await openApp(page, { hash: hashOf("eng-serving") });
  const asked: string[] = [];
  page.on("request", (r) => {
    const u = new URL(r.url());
    if (u.pathname.startsWith("/api/")) asked.push(u.pathname);
  });
  const app = page.locator(".app");
  while ((await app.getAttribute("data-step")) !== "eng-app") await press(page, "ArrowRight");
  const body = page.locator(".dg-body");
  const svg = page.locator(".stage svg[role]");
  for (let r = 0; r < PARTS.length; r++) {
    await expect(body).toHaveAttribute("data-reveal", String(r));
    for (let k = 0; k < PARTS.length; k++) {
      const word = svg.locator("text", { hasText: PARTS[k] }).first();
      if (k <= r) await expect(word, `${PARTS[k]} at part ${r + 1}`).toBeVisible();
      else await expect(word, `${PARTS[k]} before part ${k + 1}`).toBeHidden();
    }
    if (r < PARTS.length - 1) await press(page, "ArrowRight");
  }
  // The dots: the third part of four, then the left arrow takes back one part.
  await page.locator('.dots .minor[aria-label*="part 3 of 4"]').click();
  await ready(page);
  await expect(body).toHaveAttribute("data-reveal", "2");
  await press(page, "ArrowLeft");
  await expect(body).toHaveAttribute("data-reveal", "1");
  // The architecture step asks the server for nothing: the map and the engines are not on it.
  expect(asked, asked.join(", ")).toEqual([]);
});

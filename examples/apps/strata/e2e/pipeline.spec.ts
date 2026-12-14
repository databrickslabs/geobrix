// The pipeline graph step: datasets read from the pipeline's source, in three parts, and the product's own picture of it in the drawer (a labelled
// placeholder until the file client/public/img/lakeflow-graph.png is there).
import { expect, test } from "@playwright/test";
import { hashOf, openApp, press, watch } from "./helpers";

test("the pipeline graph builds in three parts and names the counts of the pipeline's source", async ({ page }) => {
  const w = watch(page);
  await openApp(page, { hash: hashOf("architecture-pipeline") });
  await expect(page.locator(".app")).toHaveAttribute("data-step", "architecture-pipeline");
  const svg = page.locator(".stage-arch .dg-body svg[role=img]");
  await expect(svg).toContainText("Silver");
  await expect(svg.locator("text", { hasText: "telemetry_rejects" }).first()).toBeHidden();
  await press(page, "ArrowRight");
  await expect(svg.locator("text", { hasText: "Registry, gold" })).toBeVisible();
  await expect(svg).toContainText("gbx_tiles_to_pmtiles");
  await press(page, "ArrowRight");
  await expect(svg.locator("text", { hasText: "telemetry_rejects" }).first()).toBeVisible();
  await expect(svg.locator("text", { hasText: "Zerobus" }).first()).toBeVisible();
  await expect(page.locator(".dg-body .legend")).toContainText("datasets read from the pipeline source");
  expect(w.errors).toEqual([]);
});

test("the drawer shows the product's graph as a labelled placeholder until the file is added, with no request for it and no broken image", async ({ page }) => {
  const w = watch(page);
  const asked: string[] = [];
  page.on("request", (r) => {
    if (r.url().includes("/img/lakeflow-graph.png")) asked.push(r.url());
  });
  await openApp(page, { hash: hashOf("architecture-pipeline") });
  await press(page, "ArrowRight");
  await press(page, "ArrowRight");
  await page.keyboard.press("u");
  await page.getByRole("button", { name: "As Lakeflow", exact: true }).click();
  const fig = page.locator("figure.product-image");
  await expect(fig).toBeVisible();
  const state = await fig.getAttribute("data-state");
  if (state === "placeholder") {
    await expect(fig.getByRole("img", { name: /not added yet/ })).toHaveText("Lakeflow pipeline graph — product UI screenshot");
    await expect(fig.locator("img")).toHaveCount(0);
    expect(asked).toEqual([]);
  } else {
    await expect(fig.locator("img")).toHaveAttribute("src", "/img/lakeflow-graph.png");
    await expect.poll(() => fig.locator("img").evaluate((i: HTMLImageElement) => i.complete && i.naturalWidth)).toBe(1600);
  }
  await expect(fig.locator("figcaption")).toHaveText("Lakeflow pipeline graph — product UI screenshot");
  expect(w.errors).toEqual([]);
});

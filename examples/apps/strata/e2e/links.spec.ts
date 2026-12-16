// Links in the presenter's words: #<topic>/<label>, and a ?cut= a colleague can open.
import { expect, test, type Page } from "@playwright/test";
import { openApp, press, watch } from "./helpers";

const tabs = (page: Page) => page.locator("nav.tabs a");
const at = (page: Page) => page.locator(".app");

test("a link names the topic and the step as they read, and the address follows the arrows", async ({ page }) => {
  const w = watch(page);
  await openApp(page, { hash: "#raster/3d-terrain", stepByStep: false });
  await expect(at(page)).toHaveAttribute("data-step", "ras-terrain");
  await press(page, "ArrowRight");
  await expect(at(page)).toHaveAttribute("data-step", "ras-change");
  expect(new URL(page.url()).hash).toBe("#raster/change");
  await page.evaluate(() => (window.location.hash = "#engines/app-serving"));
  await expect(at(page)).toHaveAttribute("data-step", "eng-app");
  // Written by hand, with capitals and a slash at the end, it still opens the step, and the address is put in its link form.
  await page.evaluate(() => (window.location.hash = "#Raster/Imagery-and-Slope/"));
  await expect(at(page)).toHaveAttribute("data-step", "ras-tiles");
  await expect.poll(() => new URL(page.url()).hash).toBe("#raster/imagery-and-slope");
  expect(w.errors).toEqual([]);
});

test("a label the topic does not have opens its first step and says so; an unknown topic opens the talk", async ({ page }) => {
  await openApp(page, { hash: "#raster/no-such-step", stepByStep: false });
  await expect(at(page)).toHaveAttribute("data-step", "ras-file");
  await expect(page.locator(".cache-toast")).toContainText("No step 'no-such-step' in Raster");
  await expect.poll(() => new URL(page.url()).hash).toBe("#raster/file-references");
  await page.evaluate(() => (window.location.hash = "#weather/today"));
  await expect(at(page)).toHaveAttribute("data-step", "architecture-scenario");
});

test("a hash that names no step is put right: the address says where the talk is", async ({ page }) => {
  await openApp(page, { hash: "#a/b/c", stepByStep: false });
  await expect(at(page)).toHaveAttribute("data-step", "architecture-scenario");
  await expect.poll(() => new URL(page.url()).hash).toBe("#architecture/scenario");
  await page.evaluate(() => (window.location.hash = "#raster/3d-terrain"));
  await expect(at(page)).toHaveAttribute("data-step", "ras-terrain");
  await page.evaluate(() => (window.location.hash = "#a/b/c"));
  await expect.poll(() => new URL(page.url()).hash).toBe("#raster/3d-terrain");
  await expect(at(page)).toHaveAttribute("data-step", "ras-terrain");
});

test("a ?cut= link applies its cut, keeps it across a reload, and leaves the address", async ({ page }) => {
  await openApp(page, { query: "cut=telemetry,raster/micro-relief,raster/bands", hash: "#raster/file-references", stepByStep: false });
  await expect(tabs(page)).toHaveText(["Architecture", "Registration", "Raster", "Engines", "Agent"]);
  await expect(page.locator(".cache-toast")).toContainText("Cut from link: 5 steps hidden.");
  const url = new URL(page.url());
  expect(url.searchParams.get("cut")).toBeNull();
  expect(url.searchParams.get("recorded")).toBe("e2e");
  expect(url.hash).toBe("#raster/file-references");
  await expect(page.locator(".dots .dot")).toHaveCount(8);
  await page.reload();
  await page.locator(".app").waitFor();
  await expect(tabs(page)).toHaveCount(5);
  await expect(page.locator(".dots .dot")).toHaveCount(8);
});

test("Show all in the link's note brings the whole talk back", async ({ page }) => {
  await openApp(page, { query: "cut=telemetry", stepByStep: false });
  await expect(tabs(page)).toHaveCount(5);
  await page.locator(".cache-toast").getByRole("button", { name: "Show all" }).click();
  await expect(tabs(page)).toHaveCount(6);
  expect(await page.evaluate(() => window.localStorage.getItem("strata-cut"))).toBe("[]");
});

test("a link to a step the cut hides opens the next shown step, and Show it brings that step back", async ({ page }) => {
  await openApp(page, { query: "cut=raster/3d-terrain", hash: "#raster/3d-terrain", stepByStep: false });
  await expect(at(page)).toHaveAttribute("data-step", "ras-change");
  const toast = page.locator(".cache-toast");
  await expect(toast).toContainText("3D terrain is hidden in this cut.");
  await toast.getByRole("button", { name: "Show it" }).click();
  await expect(at(page)).toHaveAttribute("data-step", "ras-terrain");
  await expect.poll(() => new URL(page.url()).hash).toBe("#raster/3d-terrain");
  await expect(page.locator(".dots .dot")).toHaveCount(10);
});

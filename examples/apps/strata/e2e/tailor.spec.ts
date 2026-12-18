// Tailor the talk, end to end: the dialog in the ⋯ menu shows and hides topics and steps, the talk follows, and a cut is kept and shared.
import AxeBuilder from "@axe-core/playwright";
import { expect, test, type Page } from "@playwright/test";
import { hashOf, openApp, press, ready, routeProvider, steps, THEMES, VIEWPORTS, watch } from "./helpers";

const ALL = ["Architecture", "Registration", "Raster", "Telemetry", "Engines", "Agent"];
const trigger = (page: Page) => page.getByRole("button", { name: /^More actions/ });
const dialog = (page: Page) => page.getByRole("dialog", { name: "Tailor the talk" });
const tabs = (page: Page) => page.locator("nav.tabs a");
const stepSwitch = (page: Page, label: string) => dialog(page).getByRole("switch", { name: label, exact: true });
const topicBox = (page: Page, title: string) => dialog(page).getByRole("checkbox", { name: title, exact: true });

async function openTailor(page: Page) {
  await trigger(page).click();
  await page.getByRole("button", { name: "Tailor the talk…" }).click();
  await expect(dialog(page)).toBeVisible();
}
const serious = async (page: Page) =>
  (await new AxeBuilder({ page }).analyze()).violations.filter((v) => v.impact === "serious" || v.impact === "critical").map((v) => `${v.id}: ${v.nodes.slice(0, 2).map((n) => n.target.join(" ")).join(" | ")}`);

test("a topic switched off leaves the tabs, and the ⋯ button says how many steps are hidden", async ({ page }) => {
  const w = watch(page);
  await openApp(page, { hash: hashOf("reg-formats"), stepByStep: false });
  await openTailor(page);
  await topicBox(page, "Telemetry").click();
  await expect(topicBox(page, "Telemetry")).toHaveAttribute("aria-checked", "false");
  await expect(tabs(page)).toHaveText(ALL.filter((t) => t !== "Telemetry"));
  await page.keyboard.press("Escape");
  await expect(dialog(page)).toHaveCount(0);
  await expect(trigger(page)).toBeFocused();
  await expect(trigger(page)).toHaveAttribute("aria-label", "More actions, 3 hidden");
  await expect(page.locator(".cut-badge")).toHaveText("3 hidden");
  expect(w.errors).toEqual([]);
});

test("a step switched off: the dots, the positions and the arrows pass it", async ({ page }) => {
  await openApp(page, { hash: hashOf("reg-formats"), stepByStep: false });
  await expect(page.locator(".foot-step")).toHaveText("Formats · 2 of 7");
  await openTailor(page);
  await stepSwitch(page, "Spatial type").click();
  await expect(topicBox(page, "Registration")).toHaveAttribute("aria-checked", "mixed");
  await page.keyboard.press("Escape");
  await expect(page.locator(".dots .dot")).toHaveCount(6);
  await expect(page.locator(".foot-step")).toHaveText("Formats · 2 of 6");
  await press(page, "ArrowRight");
  await expect(page.locator(".app")).toHaveAttribute("data-step", "reg-registry");
  await press(page, "ArrowRight");
  await expect(page.locator(".app")).toHaveAttribute("data-step", "reg-complex");
  await expect(page.locator(".foot-step")).toHaveText("Complex polygon · 4 of 6");
  await press(page, "ArrowLeft");
  await expect(page.locator(".app")).toHaveAttribute("data-step", "reg-registry");
});

test("Only shows one topic and the talk moves into it; Show all brings the rest back", async ({ page }) => {
  await openApp(page, { hash: hashOf("architecture-scenario"), stepByStep: false });
  await openTailor(page);
  await dialog(page).getByRole("button", { name: "Only Raster" }).click();
  await expect(tabs(page)).toHaveText(["Raster"]);
  await expect(page.locator(".app")).toHaveAttribute("data-step", "ras-file");
  await expect.poll(() => new URL(page.url()).hash).toBe("#raster/file-references");
  await dialog(page).getByRole("button", { name: "Show all" }).click();
  await expect(tabs(page)).toHaveText(ALL);
  await expect(page.locator(".app")).toHaveAttribute("data-step", "ras-file");
  await expect(dialog(page).getByRole("button", { name: "Show all" })).toBeDisabled();
});

test("the last step on cannot be switched off, and its tooltip says why", async ({ page }) => {
  await openApp(page, { hash: hashOf("agent-genie"), stepByStep: false });
  await openTailor(page);
  await dialog(page).getByRole("button", { name: "Only Agent" }).click();
  // The Agent topic has two steps now: with the second off, Genie is the last one on.
  await stepSwitch(page, "Agents and tools").click();
  const genie = stepSwitch(page, "Genie");
  await expect(genie).toHaveAttribute("aria-disabled", "true");
  // The topic is mixed (one step on, one off), so its box still offers to show all of it.
  await expect(topicBox(page, "Agent")).toHaveAttribute("aria-checked", "mixed");
  // The tooltip first: a hover that starts where a click just was fires no pointer event.
  await genie.hover();
  await expect(page.locator("#strata-tip")).toContainText("At least one stays shown");
  await genie.click({ force: true });
  await expect(genie).toHaveAttribute("aria-checked", "true");
  await expect(tabs(page)).toHaveText(["Agent"]);
});

test("hiding the step in view moves the talk on, and the address follows", async ({ page }) => {
  await openApp(page, { hash: hashOf("ras-bands"), stepByStep: false });
  await openTailor(page);
  await stepSwitch(page, "Bands").click();
  await expect(page.locator(".app")).toHaveAttribute("data-step", "ras-micro");
  await expect.poll(() => new URL(page.url()).hash).toBe("#raster/micro-relief");
});

test("a preset keeps a cut by name; a name in use asks first; apply and delete", async ({ page }) => {
  await openApp(page, { hash: hashOf("reg-formats"), stepByStep: false });
  await openTailor(page);
  const d = dialog(page);
  await topicBox(page, "Telemetry").click();
  await d.getByRole("button", { name: "Save as preset…" }).click();
  await d.getByLabel("Preset name").fill("Short slot");
  await d.getByRole("button", { name: "Save", exact: true }).click();
  await expect(d.getByRole("list", { name: "Presets" }).getByRole("button", { name: "Short slot", exact: true })).toBeVisible();
  await d.getByRole("button", { name: "Show all" }).click();
  await expect(tabs(page)).toHaveCount(6);
  await d.getByRole("button", { name: "Short slot", exact: true }).click();
  await expect(tabs(page)).toHaveCount(5);
  await stepSwitch(page, "Bands").click();
  await d.getByRole("button", { name: "Save as preset…" }).click();
  await d.getByLabel("Preset name").fill("short SLOT");
  await d.getByRole("button", { name: "Save", exact: true }).click();
  await expect(d).toContainText("Replace the preset “Short slot”?");
  await d.getByRole("button", { name: "Replace" }).click();
  await expect(d.getByRole("list", { name: "Presets" }).getByRole("listitem")).toHaveCount(1);
  await d.getByRole("button", { name: "Delete preset short SLOT" }).click();
  await expect(d.getByRole("list", { name: "Presets" })).toHaveCount(0);
  expect(await page.evaluate(() => window.localStorage.getItem("strata-cut-presets"))).toBe("[]");
});

test("Enter in the preset name field saves once: a name in use asks first, a new name is added and the field closes", async ({ page }) => {
  await openApp(page, { hash: hashOf("reg-formats"), stepByStep: false });
  await openTailor(page);
  const d = dialog(page);
  const list = d.getByRole("list", { name: "Presets" }).getByRole("listitem");
  await topicBox(page, "Telemetry").click();
  await d.getByRole("button", { name: "Save as preset…" }).click();
  await d.getByLabel("Preset name").fill("Short slot");
  await d.getByLabel("Preset name").press("Enter");
  await expect(list).toHaveCount(1);
  await expect(d.getByRole("button", { name: "Save as preset…" })).toBeFocused();
  await expect(d.getByLabel("Preset name")).toHaveCount(0);
  const kept = () => page.evaluate(() => window.localStorage.getItem("strata-cut-presets"));
  const before = await kept();
  // A name in use: Enter asks, and only the Replace button replaces.
  await stepSwitch(page, "Bands").click();
  await d.getByRole("button", { name: "Save as preset…" }).click();
  await d.getByLabel("Preset name").fill("short slot");
  await d.getByLabel("Preset name").press("Enter");
  await expect(d).toContainText("Replace the preset “Short slot”?");
  await expect(d.getByRole("button", { name: "Replace" })).toBeFocused();
  await expect(list).toHaveCount(1);
  expect(await kept()).toBe(before);
});

test("the cut stays across a reload and through Clear cache", async ({ page }) => {
  await openApp(page, { hash: hashOf("ras-file"), stepByStep: false });
  await openTailor(page);
  await stepSwitch(page, "Bands").click();
  await page.keyboard.press("Escape");
  await page.reload();
  await page.locator(".app").waitFor();
  await ready(page);
  await expect(page.locator(".foot-step")).toContainText("of 9");
  await trigger(page).click();
  await page.getByRole("button", { name: /^Clear cache/ }).click();
  await page.getByRole("alertdialog").getByRole("button", { name: "Clear cache" }).click();
  await expect(page.locator(".cache-toast")).toContainText("Cache cleared.");
  await page.reload();
  await page.locator(".app").waitFor();
  await ready(page);
  await expect(page.locator(".foot-step")).toContainText("of 9");
  expect(JSON.parse((await page.evaluate(() => window.localStorage.getItem("strata-cut")))!)).toEqual(["ras-bands"]);
});

test("Copy link gives the address with the cut; a fresh browser opens the same cut", async ({ page, browser }) => {
  await page.addInitScript(() => {
    Object.defineProperty(navigator, "clipboard", {
      configurable: true,
      value: {
        writeText: async (t: string) => {
          (window as unknown as { __copied: string }).__copied = t;
        },
      },
    });
  });
  await openApp(page, { hash: hashOf("reg-formats"), stepByStep: false });
  await openTailor(page);
  await topicBox(page, "Telemetry").click();
  await stepSwitch(page, "Micro-relief").click();
  await dialog(page).getByRole("button", { name: "Copy link" }).click();
  await expect(page.locator(".cache-toast")).toContainText("Link copied");
  const link = await page.evaluate(() => (window as unknown as { __copied: string }).__copied);
  expect(new URL(link).searchParams.get("cut")).toBe("raster/micro-relief,telemetry");
  expect(new URL(link).hash).toBe("");
  // The first page is done: two live maps in one browser starve the new page, and its toast (8 s) would go before the checks reach it.
  await page.close();
  const ctx = await browser.newContext();
  const other = await ctx.newPage();
  await routeProvider(other);
  await other.goto(link);
  await other.locator(".app").waitFor();
  await expect(other.locator(".cache-toast")).toContainText("Cut from link: 4 steps hidden.");
  await expect(tabs(other)).toHaveText(ALL.filter((t) => t !== "Telemetry"));
  expect(new URL(other.url()).searchParams.get("cut")).toBeNull();
  // dispatchEvent: the toast stays 8 s, and a click that waits for a busy page to be stable can outlast it.
  await other.locator(".cache-toast").getByRole("button", { name: "Show all" }).dispatchEvent("click");
  await expect(tabs(other)).toHaveText(ALL);
  await ctx.close();
});

for (const theme of THEMES) {
  test(`axe: the Tailor dialog with a mixed topic, the last-on guard and the preset field, ${theme} theme`, async ({ page }) => {
    await openApp(page, { theme, hash: hashOf("reg-formats"), stepByStep: false });
    await openTailor(page);
    await stepSwitch(page, "Bands").click();
    expect(await serious(page)).toEqual([]);
    await dialog(page).getByRole("button", { name: "Only Agent" }).click();
    // The talk moved to the Agent step: axe reads colours once its entrance animation is over.
    await ready(page);
    expect(await serious(page)).toEqual([]);
    await dialog(page).getByRole("button", { name: "Save as preset…" }).click();
    expect(await serious(page)).toEqual([]);
  });
}

for (const vp of VIEWPORTS) {
  test(`the dialog fits ${vp.width}x${vp.height}: every switch on screen, nothing scrolls`, async ({ page }) => {
    await page.setViewportSize(vp);
    await openApp(page, { hash: hashOf("reg-formats"), stepByStep: false });
    await openTailor(page);
    await dialog(page).getByRole("button", { name: "Save as preset…" }).click();
    const m = await dialog(page).evaluate((d) => {
      const r = d.getBoundingClientRect();
      const body = d.querySelector(".tailor-body") as HTMLElement;
      const switches = [...d.querySelectorAll(".tailor-switch")];
      const out = switches.filter((s) => {
        const b = s.getBoundingClientRect();
        return b.top < r.top || b.bottom > r.bottom || b.left < r.left || b.right > r.right;
      }).length;
      return { top: r.top, left: r.left, bottom: r.bottom, right: r.right, vw: innerWidth, vh: innerHeight, over: body.scrollHeight - body.clientHeight, out, count: switches.length, page: document.documentElement.scrollHeight - innerHeight };
    });
    expect(m.count).toBe(6 + 36);
    expect(m.top).toBeGreaterThanOrEqual(0);
    expect(m.left).toBeGreaterThanOrEqual(0);
    expect(m.bottom).toBeLessThanOrEqual(m.vh);
    expect(m.right).toBeLessThanOrEqual(m.vw);
    expect(m.over, "the list fits without scrolling").toBeLessThanOrEqual(1);
    expect(m.out, "every switch inside the dialog").toBe(0);
    expect(m.page, "the page does not scroll").toBeLessThanOrEqual(0);
  });
}

test("with a cut on, the top bar holds one row at 1280x720 with the longest mode chip", async ({ page }) => {
  await page.setViewportSize(VIEWPORTS[0]);
  await page.route("**/api/mode", (r) => r.fulfill({ json: { mode: "local-live", readOnly: false } }));
  const cut = "raster/bands,raster/micro-relief,raster/methane,raster/viewshed,registration/spatial-type,registration/levels-of-detail,engines/screening,architecture/what-is-new,architecture/pipeline,telemetry/replay";
  await openApp(page, { hash: hashOf("reg-complex"), query: `cut=${cut}`, stepByStep: false });
  await expect(page.locator(".cut-badge")).toHaveText("10 hidden");
  await expect(tabs(page)).toHaveCount(6);
  const m = await page.locator(".chrome-row").evaluate((row) => {
    const r = row.getBoundingClientRect();
    const kids = [...row.querySelectorAll("a, button, .data-chip, .mode-chip, nav *")].map((e) => e.getBoundingClientRect()).filter((b) => b.width > 0);
    return { height: r.height, right: Math.max(...kids.map((b) => b.right)), scroll: row.scrollWidth - row.clientWidth, vw: window.innerWidth };
  });
  expect(m.height, "one row").toBeLessThan(64);
  expect(m.scroll, "nothing scrolls sideways").toBeLessThanOrEqual(0);
  expect(m.right, "nothing past the right edge").toBeLessThanOrEqual(m.vw);
});

test("a linked cut, then a change in the dialog: the dialog's cut is what a reload keeps, and the link spoke once", async ({ page }) => {
  // Every toast the page shows, kept across the reload. The "same as the last one" check lives in the page load, not in storage, so the same text
  // shown again after the reload is counted again.
  await page.addInitScript(() => {
    let last = "";
    new MutationObserver(() => {
      const t = document.querySelector(".cache-toast-text")?.textContent ?? "";
      if (t && t !== last) {
        const seen: string[] = JSON.parse(window.sessionStorage.getItem("toasts") ?? "[]");
        window.sessionStorage.setItem("toasts", JSON.stringify([...seen, t]));
      }
      last = t;
    }).observe(document, { childList: true, subtree: true, characterData: true });
  });
  await openApp(page, { hash: hashOf("reg-formats"), query: "cut=telemetry", stepByStep: false });
  await expect(page.locator(".cache-toast")).toContainText("Cut from link:");
  await expect(tabs(page)).toHaveText(ALL.filter((t) => t !== "Telemetry"));
  await openTailor(page);
  await topicBox(page, "Telemetry").click();
  await stepSwitch(page, "Bands").click();
  await page.keyboard.press("Escape");
  await page.reload();
  await page.locator(".app").waitFor();
  await ready(page);
  // The dialog's cut, not the linked one: Telemetry is back, Bands is hidden.
  await expect(tabs(page)).toHaveText(ALL);
  await openTailor(page);
  await expect(stepSwitch(page, "Bands")).toHaveAttribute("aria-checked", "false");
  await expect(topicBox(page, "Telemetry")).toHaveAttribute("aria-checked", "true");
  expect(JSON.parse((await page.evaluate(() => window.localStorage.getItem("strata-cut")))!)).toEqual(["ras-bands"]);
  // The boot moment is over (the app is ready and the dialog has been opened and read) before the log is read.
  const seen = JSON.parse((await page.evaluate(() => window.sessionStorage.getItem("toasts")))!) as string[];
  expect(seen, "one boot toast: the link spoke once, the reload said nothing").toEqual(["Cut from link: 3 steps hidden."]);
});

test("a kept cut that hides every step opens the whole talk, and says so", async ({ page }) => {
  const every = steps().map((s) => s.id);
  // Only the first visit: the cut the page rewrote is what a reload finds.
  await page.addInitScript((ids) => {
    if (!window.localStorage.getItem("strata-cut")) window.localStorage.setItem("strata-cut", JSON.stringify(ids));
  }, every);
  await openApp(page, { hash: hashOf("reg-formats"), stepByStep: false });
  await expect(page.locator(".cache-toast")).toContainText("The kept cut hid every step, so the whole talk is shown.");
  await expect(tabs(page)).toHaveText(ALL);
  await expect(page.locator(".cut-badge")).toHaveCount(0);
  // The cut is rewritten as no cut: a reload opens the whole talk and says nothing.
  expect(await page.evaluate(() => window.localStorage.getItem("strata-cut"))).toBe("[]");
  await page.reload();
  await page.locator(".app").waitFor();
  await expect(tabs(page)).toHaveText(ALL);
  await expect(page.locator(".cache-toast")).toHaveCount(0);
});

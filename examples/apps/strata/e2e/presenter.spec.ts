// The whole presenter path, in recorded mode: every step of every act with the right arrow, then back with the left.
// Each step draws its kind, and none of them needs a scrollbar, at both stage sizes and in both themes.
import { expect, test, type Page } from "@playwright/test";
import { hashOf, openApp, overflows, positions, press, ready, requestOf, THEMES, VIEWPORTS, watch, type Position } from "./helpers";

const all = positions();

async function expectKind(page: Page, p: Position) {
  const app = page.locator(".app");
  await expect(app).toHaveAttribute("data-kind", p.kind);
  await expect(app).toHaveAttribute("data-step", p.id);
  const map = page.locator(".map-layer");
  if (p.kind === "architecture") {
    // no map: the layer is there but hidden, and the diagram fills the stage
    await expect(map).toBeHidden();
    await expect(page.locator(".stage-arch .dg-body")).toBeVisible();
    await expect(page.locator(".stage-arch .dg-body")).toHaveAttribute("data-reveal", String(p.reveal));
  } else if (p.kind === "map") {
    await expect(map).toBeVisible();
    await expect(page.locator(".map-layer canvas").first()).toBeVisible();
    await expect(page.locator(".stage-map .caption.card")).toBeVisible();
  } else {
    await expect(page.locator(".stage-panel .panel-body")).toBeVisible();
    await expect(page.locator(".stage-panel .panel-title")).toBeVisible();
    // a panel about the map sits over a dimmed map; the others have none
    if (p.overMap) {
      await expect(map).toBeVisible();
      await expect(map).toHaveClass(/is-dimmed/);
    } else await expect(map).toBeHidden();
  }
}

async function expectNoScroll(page: Page, p: Position) {
  const found = await overflows(page);
  // soft: one run lists every step that overflows, not just the first
  expect.soft(found, `${p.act}/${p.id} (reveal ${p.reveal}) overflows`).toEqual([]);
}

for (const theme of THEMES) {
  for (const viewport of VIEWPORTS) {
    test(`walks every step forward and back, no scrollbars: ${viewport.width}x${viewport.height}, ${theme} theme`, async ({ page }) => {
      await page.setViewportSize(viewport);
      const w = watch(page);
      await openApp(page, { theme });
      await expect(page.locator("footer.foot")).toContainText(/recorded/i);

      await expectKind(page, all[0]);
      await expectNoScroll(page, all[0]);
      for (const p of all.slice(1)) {
        await press(page, "ArrowRight");
        await expectKind(page, p);
        await expectNoScroll(page, p);
      }
      // the final step is reached: the last act, its last step, its last reveal
      const last = all[all.length - 1];
      expect(new URL(page.url()).hash).toBe(hashOf(last.id));
      await expect(page.locator(".app")).toHaveAttribute("data-step", last.id);

      for (const p of [...all].reverse().slice(1)) {
        await press(page, "ArrowLeft");
        await expectKind(page, p);
        await expectNoScroll(page, p);
      }
      expect(new URL(page.url()).hash).toBe(hashOf(all[0].id));
      expect(w.errors, "console errors").toEqual([]);
    });
  }
}

test("the right arrow stops at the end and the left arrow at the start", async ({ page }) => {
  await openApp(page, { hash: hashOf(all[all.length - 1].id) });
  // the last step has a few reveals; pressing past them changes nothing
  for (let i = 0; i < 6; i++) await page.keyboard.press("ArrowRight");
  await ready(page);
  const at = new URL(page.url()).hash;
  const request = await requestOf(page);
  await page.keyboard.press("ArrowRight");
  // two frames: the key has been handled, whatever it would have done
  await page.evaluate(() => new Promise((r) => requestAnimationFrame(() => requestAnimationFrame(r))));
  expect(new URL(page.url()).hash).toBe(at);
  expect(await requestOf(page)).toBe(request);
});

test("in recorded mode the answers come from the recording, and the footer says so", async ({ page }) => {
  const hits: string[] = [];
  page.on("response", (r) => {
    if (r.url().includes("/api/") && r.headers()["x-strata-recorded"] === "hit") hits.push(new URL(r.url()).pathname);
  });
  await openApp(page, { hash: "#registration/registry" });
  await expect(page.locator(".badge-recorded")).toHaveText("recorded · e2e");
  await expect(page.locator("footer.foot")).toContainText("Recorded");
  await expect.poll(() => hits.some((h) => h.startsWith("/api/analytics/query/registry"))).toBe(true);
  // the registry rows are on the screen
  await expect(page.locator(".stage-panel .panel-body")).not.toBeEmpty();
});

test("the R key switches between recorded and live", async ({ page }) => {
  await openApp(page, { hash: "#registration/registry" });
  await expect(page.locator(".badge-recorded")).toBeVisible();
  await page.keyboard.press("r");
  await expect(page.locator(".badge-recorded")).toBeHidden();
  await expect(page.getByRole("switch", { name: "Live" })).toBeVisible();
  await page.keyboard.press("r");
  await expect(page.locator(".badge-recorded")).toHaveText("recorded · e2e");
});

/** What one count of the recorded-mode popover says now. */
const counted = async (page: Page, k: "played" | "live" | "refused") => Number(await page.locator(`.rec-pop [data-count="${k}"] dd`).innerText());

test("nothing about the recording is on the screen until its label is clicked; then the popover says what it is and what this session has had", async ({ page }) => {
  await openApp(page, { hash: "#registration/registry" });
  const label = page.locator(".foot .badge-recorded");
  await expect(page.locator(".rec-pop")).toHaveCount(0);
  await expect(label).toHaveAttribute("data-tip", "Recorded mode: click for details");
  await label.click();
  const pop = page.getByRole("dialog", { name: "Recorded mode" });
  await expect(pop).toBeVisible();
  await expect(label).toHaveAttribute("aria-expanded", "true");
  await expect(pop).toContainText("e2e");
  // the date and time are the recording's own manifest (a fixed instant), shown in the viewer's zone
  await expect(pop.locator('[data-field="when"]')).toHaveText(/^Recorded: Dec 1[45], 2026, \d{1,2}:\d{2}\s?[AP]M$/);
  await expect(pop.locator('[data-field="holds"]')).toHaveText(/^Holds \d+ calls$/);
  await expect(pop).toContainText("Map tiles from the Volume always load live; an engine tile the recording lacks comes from the Volume, marked.");
  // the registry's queries played from the recording; nothing was refused or sent live yet
  expect(await counted(page, "played")).toBeGreaterThan(0);
  expect(await counted(page, "refused")).toBe(0);
});

test("the counts follow a read the recording lacks, which goes live, and a call it refuses as not sent", async ({ page }) => {
  await openApp(page, { hash: "#registration/registry" });
  await page.locator(".foot .badge-recorded").click();
  const live = await counted(page, "live");
  const refused = await counted(page, "refused");
  const played = await counted(page, "played");
  // through the page's own fetch, as the app's calls go: an engine tile the recording lacks, and a POST no route reads
  const [tile, post] = await page.evaluate(async () => {
    const t = await fetch("/api/tiles/rt/vector_basin/7/26/54");
    const p = await fetch("/api/not/a/read", { method: "POST", headers: { "content-type": "application/json" }, body: "{}" });
    return [t.headers.get("x-strata-recorded"), p.status];
  });
  expect(tile).toBe("miss");
  expect(post).toBe(409);
  await expect.poll(() => counted(page, "live")).toBe(live + 1);
  await expect.poll(() => counted(page, "refused")).toBe(refused + 1);
  expect(await counted(page, "played")).toBeGreaterThanOrEqual(played);
});

test("Escape closes the popover and the focus goes back to the label; Go live is the R key", async ({ page }) => {
  await openApp(page, { hash: "#registration/registry" });
  const label = page.locator(".foot .badge-recorded");
  await label.click();
  await expect(page.locator(".rec-pop")).toBeVisible();
  await page.keyboard.press("Tab");
  await expect(page.locator(".rec-pop .rec-pop-live")).toBeFocused();
  await page.keyboard.press("Escape");
  await expect(page.locator(".rec-pop")).toHaveCount(0);
  await expect(label).toBeFocused();
  await label.click();
  await page.locator(".rec-pop .rec-pop-live").click();
  await expect(page.locator(".badge-recorded")).toHaveCount(0);
  const chip = page.getByRole("switch", { name: "Live" });
  await expect(chip).toBeVisible();
  await expect(chip).toBeFocused();
});

test("in live mode the Live chip has a tooltip and nothing else is added to the footer", async ({ page }) => {
  await openApp(page, { hash: "#registration/registry", recorded: false });
  const chip = page.getByRole("switch", { name: "Live" });
  await expect(chip).toHaveAttribute("data-tip", "Live: every answer comes from the workspace now. R switches to recorded");
  await expect(page.locator(".foot .badge-recorded, .rec-pop")).toHaveCount(0);
});

test("a Volume tile stays live in recorded mode, and an engine tile that was not recorded comes from the Volume", async ({ page }) => {
  const sources: string[] = [];
  page.on("response", (r) => {
    if (/\/api\/tiles\/(volume|dbsql|rt)\//.test(r.url())) sources.push(`${new URL(r.url()).pathname.split("/")[3]}:${r.headers()["x-strata-recorded"] ?? "-"}`);
  });
  await openApp(page, { hash: "#registration/complex-polygon" });
  const res = await page.request.get("/api/tiles/rt/vector_basin/7/26/54", { headers: { "x-strata-recorded": "1", "x-strata-recording": "e2e", "x-strata-session": "t" } });
  expect(res.headers()["x-strata-recorded"]).toBe("miss");
  expect(res.headers()["x-strata-source"]).toBe("volume;fallback=not-recorded");
  const vol = await page.request.get("/api/tiles/volume/vector_basin/7/26/54", { headers: { "x-strata-recorded": "1", "x-strata-recording": "e2e" } });
  expect(vol.headers()["x-strata-source"]).toMatch(/^volume/);
  expect(sources.every((s) => !s.endsWith(":hit"))).toBe(true);
});

test("the presenter menu opens with Shift+P, lists the recordings and closes with Escape", async ({ page }) => {
  await openApp(page);
  await expect(page.getByRole("dialog", { name: "Presenter menu" })).toBeHidden();
  await page.keyboard.press("Shift+P");
  const menu = page.getByRole("dialog", { name: "Presenter menu" });
  await expect(menu).toBeVisible();
  await expect(menu.getByRole("combobox")).toHaveValue("e2e");
  await expect(menu.getByRole("button", { name: "Start rehearsal" })).toBeEnabled();
  await page.keyboard.press("Escape");
  await expect(menu).toBeHidden();
});

test("?presenter=1 opens the menu, and a rehearsal starts and stops from it", async ({ page }) => {
  // The recording folder of the tests is read-only for them: the server's answers are stood in for here.
  let recording: string | null = null;
  const status = () => ({ enabled: true, root: "/r", recording, captured: recording ? 4 : 0, skipped: 0, bytes: 2048, maxBytes: 50 * 1024 * 1024, full: false, error: null });
  await page.route("**/api/recordings", (route) => route.fulfill({ json: { names: ["e2e"], rehearsal: true } }));
  await page.route("**/api/rehearse/**", async (route) => {
    const u = new URL(route.request().url());
    if (u.pathname.endsWith("/start")) recording = (route.request().postDataJSON() as { name: string }).name;
    if (u.pathname.endsWith("/stop")) recording = null;
    return route.fulfill({ json: status() });
  });
  await openApp(page, { query: "presenter=1" });
  const menu = page.getByRole("dialog", { name: "Presenter menu" });
  await expect(menu).toBeVisible();
  await menu.getByRole("button", { name: "Start rehearsal" }).click();
  await expect(menu.getByRole("status")).toContainText("Recording rehearsal-");
  await expect(menu.getByRole("button", { name: "Stop" })).toBeEnabled();
  await menu.getByRole("button", { name: "Stop" }).click();
  await expect(menu.getByRole("status")).toContainText("Not recording");
  // the arrow keys still walk the talk with the menu open
  const before = await requestOf(page);
  await page.locator("body").click({ position: { x: 5, y: 5 } });
  await page.keyboard.press("ArrowRight");
  await expect.poll(() => requestOf(page)).not.toBe(before);
});

test("in recorded mode the menu cannot start a rehearsal: the server says it was not sent, politely", async ({ page }) => {
  await openApp(page, { query: "presenter=1" });
  const menu = page.getByRole("dialog", { name: "Presenter menu" });
  await menu.getByRole("button", { name: "Start rehearsal" }).click();
  await expect(menu).toContainText("Recorded mode: this was not sent. Press R to go live.");
  // and nothing started
  expect((await (await page.request.get("/api/rehearse/status")).json()).recording).toBeNull();
});

test("in recorded mode a call that changes something is refused, not sent live, when the recording lacks it", async ({ page }) => {
  const headers = { "x-strata-recorded": "1", "x-strata-recording": "e2e", "x-strata-session": "t", "content-type": "application/json" };
  for (const route of ["/api/engines/burst", "/api/lakebase/aoi"]) {
    const res = await page.request.post(route, { headers, data: { users: 5, seconds: 1 } });
    expect(res.status(), route).toBe(409);
    expect(await res.json(), route).toEqual({ recorded: true, sent: false, message: "recorded mode: not sent" });
  }
  // typed another way it is the same route to Express, and the same refusal
  for (const route of ["/api/engines/burst/", "/api/Engines/Burst", "/api/lakebase/aoi/", "/api/new/route"]) {
    const res = await page.request.post(route, { headers, data: {} });
    expect(res.status(), route).toBe(409);
  }
  // a variant of a call the recording has is answered from it
  const stop = await page.request.post("/api/Replay/Stop/", { headers, data: {} });
  expect(stop.headers()["x-strata-recorded"]).toBe("hit");
  // the replay's start is in the recording
  const start = await page.request.post("/api/replay/start", { headers, data: {} });
  expect(start.status()).toBe(200);
  expect(start.headers()["x-strata-recorded"]).toBe("hit");
});

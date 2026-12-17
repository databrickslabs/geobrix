// "This map area" on the Genie Agent's dock: the switch beside Ask, the note a typed question carries, none for a checked question or with the switch off,
// the disabled switch in recorded mode, and the cue on an answer asked for an earlier map area after a far pan.
import { expect, test, type Page } from "@playwright/test";
import { hashOf, openApp, watch } from "./helpers";

interface Posted {
  content: string;
  conversationId?: string;
}

/** Genie answers every question with one row; what was posted is kept. */
async function genie(page: Page): Promise<Posted[]> {
  const posted: Posted[] = [];
  await page.route("**/api/genie/default/messages", async (route) => {
    const body = JSON.parse(route.request().postData() ?? "{}") as Posted;
    posted.push(body);
    const events = [
      { type: "message_start", conversationId: `conv-${posted.length}`, messageId: "m1", spaceId: "s1" },
      { type: "status", status: "EXECUTING_QUERY" },
      { type: "message_result", message: { status: "COMPLETED", content: "Done.", attachments: [{ query: { query: "SELECT 680 AS wells" } }, { text: { content: "680 wells." } }] } },
      { type: "query_result", data: { manifest: { schema: { columns: [{ name: "wells" }] } }, result: { data_array: [["680"]] } } },
    ];
    await route.fulfill({ status: 200, contentType: "text/event-stream", body: events.map((e) => `data: ${JSON.stringify(e)}\n\n`).join("") });
  });
  return posted;
}

const live = (page: Page) => openApp(page, { hash: hashOf("agent-genie"), stepByStep: false, recorded: false });
const scope = (page: Page, name: string) => page.locator(".agent-scope").getByRole("button", { name, exact: true });
const typeAndAsk = async (page: Page, text: string) => {
  await page.locator(".agent textarea").fill(text);
  await page.locator(".agent button.btn-primary").click();
  await expect(page.locator(".agent")).toHaveAttribute("data-state", "done");
};

test("beside Ask is a labelled pair, This map area on; a typed question carries the polygon and the layers, and its words as typed", async ({ page }) => {
  const w = watch(page);
  const posted = await genie(page);
  await live(page);
  const group = page.getByRole("group", { name: "What the question is asked about" });
  await expect(group).toBeVisible();
  await expect(scope(page, "This map area")).toHaveAttribute("aria-pressed", "true");
  await expect(scope(page, "All data")).toHaveAttribute("aria-pressed", "false");
  await typeAndAsk(page, "How many wells are there?");
  expect(posted).toHaveLength(1);
  const [question, note] = posted[0].content.split("\n\n");
  expect(question).toBe("How many wells are there?");
  expect(note).toMatch(/^Answer for this map area only: POLYGON\(\(-?\d+\.\d{4} -?\d+\.\d{4}, /);
  expect(note).toContain("WGS 84 lon/lat. Use ST_Intersects with ST_GeomFromText of that polygon, 4326, on the geometry columns.");
  expect(note).toContain("The map shows: Shaded relief of the basin, The two leases, Wells of the basin, Pipelines of the basin.");
  expect(note.trim().split(/\s+/).length).toBeLessThanOrEqual(60);
  // What the dock shows is the question as typed.
  await expect(page.locator(".agent textarea")).toHaveValue("How many wells are there?");
  expect(w.errors, "console errors").toEqual([]);
});

test("the polygon is the map box less the strip the open dock covers: its south edge is above the view's own", async ({ page }) => {
  const posted = await genie(page);
  await live(page);
  await typeAndAsk(page, "How many wells are there?");
  const ring = /POLYGON\(\(([^)]+)\)\)/.exec(posted[0].content)![1].split(", ").map((p) => p.split(" ").map(Number));
  const [west, south] = ring[0];
  const [east, north] = ring[2];
  expect(east).toBeGreaterThan(west);
  expect(north).toBeGreaterThan(south);
  // The Genie step's view is the basin box [-104.05, 31.25, -102.75, 32.05] fitted to the stage: the dock covers its lower part.
  expect(south).toBeGreaterThan(31.25);
  expect(north).toBeLessThanOrEqual(32.2);
});

test("with All data on, the same question goes with its words alone; This map area puts the note back", async ({ page }) => {
  const posted = await genie(page);
  await live(page);
  await scope(page, "All data").click();
  await expect(scope(page, "All data")).toHaveAttribute("aria-pressed", "true");
  await typeAndAsk(page, "How many wells are there?");
  expect(posted[0]).toEqual({ content: "How many wells are there?" });
  await scope(page, "This map area").click();
  await typeAndAsk(page, "Which pipelines are here?");
  expect(posted[1].content).toContain("\n\nAnswer for this map area only: POLYGON((");
});

test("the switch is reached and set with the keyboard", async ({ page }) => {
  await genie(page);
  await live(page);
  await scope(page, "All data").focus();
  await page.keyboard.press("Space");
  await expect(scope(page, "All data")).toHaveAttribute("aria-pressed", "true");
  await page.keyboard.press("Shift+Tab");
  await expect(scope(page, "This map area")).toBeFocused();
  await page.keyboard.press("Enter");
  await expect(scope(page, "This map area")).toHaveAttribute("aria-pressed", "true");
});

test("a checked chip is sent as checked, with no note, and wears an all-data tag with its tooltip while the switch is on", async ({ page }) => {
  const posted = await genie(page);
  await live(page);
  const chip = page.locator('button[data-question="q5"]');
  await expect(chip.locator(".agent-q-scope")).toHaveText("all data");
  await expect(chip).toHaveAttribute("data-tip", /Checked across all data; asks the same way\./);
  await chip.click();
  await expect(page.locator(".agent")).toHaveAttribute("data-state", "done");
  expect(posted[0].content).not.toContain("Answer for this map area only");
  await scope(page, "All data").click();
  await expect(chip.locator(".agent-q-scope")).toHaveCount(0);
});

test("the box left on the start question asks it as checked, with no note", async ({ page }) => {
  const posted = await genie(page);
  await live(page);
  await page.locator(".agent button.btn-primary").click();
  await expect(page.locator(".agent")).toHaveAttribute("data-state", "done");
  expect(posted[0].content).toBe("Draw a 2 km circle around the falling stream gauge with the lowest latest reading, and tell me how steep, how high and how disturbed the ground around it is.");
});

test("recorded mode asks across all data: the switch is disabled with its tooltip, no chip is tagged, and a typed question goes with no note", async ({ page }) => {
  const posted = await genie(page);
  await openApp(page, { hash: hashOf("agent-genie"), stepByStep: false });
  await expect(scope(page, "This map area")).toBeDisabled();
  await expect(scope(page, "All data")).toBeDisabled();
  await expect(scope(page, "All data")).toHaveAttribute("aria-pressed", "true");
  await expect(page.locator(".agent-scope")).toHaveAttribute("data-tip", /Recorded answers are matched on the question; asks across all data/);
  await expect(page.locator(".agent-q-scope")).toHaveCount(0);
  await page.locator(".agent textarea").fill("Which pads are new since 2020?");
  await page.locator(".agent button.btn-primary").click();
  await expect.poll(() => posted.length).toBe(1);
  expect(posted[0]).toEqual({ content: "Which pads are new since 2020?" });
});

test("after a far pan the answer says it was asked for an earlier map area; Ask again here asks for the view now, and the cue goes", async ({ page }) => {
  const posted = await genie(page);
  await live(page);
  await typeAndAsk(page, "How many wells are there?");
  const cue = page.locator("[data-earlier-area]");
  await expect(cue).toHaveCount(0);
  // Two drags across the top of the map, clear of the dock: each carries the view most of its width.
  const surface = (await page.locator(".map-surface").first().boundingBox())!;
  const y = surface.y + 90;
  for (let i = 0; i < 2; i++) {
    await page.mouse.move(surface.x + surface.width * 0.85, y);
    await page.mouse.down();
    await page.mouse.move(surface.x + surface.width * 0.15, y, { steps: 8 });
    await page.mouse.up();
    await page.waitForTimeout(400);
  }
  await expect(cue).toContainText("Asked for an earlier map area");
  expect(posted).toHaveLength(1);
  await cue.getByRole("button", { name: "Ask again here" }).click();
  await expect(page.locator(".agent")).toHaveAttribute("data-state", "done");
  await expect.poll(() => posted.length).toBe(2);
  expect(posted[1].content.split("\n\n")[0]).toBe("How many wells are there?");
  expect(posted[1].content).not.toBe(posted[0].content);
  await expect(cue).toHaveCount(0);
});

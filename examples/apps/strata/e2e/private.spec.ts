// The optional private step, end to end. Two more servers (see playwright.config.ts) hold the same made-up private file in a temp folder,
// one with STRATA_PRIVATE_CONTENT=1 and one with it off; the main server has no file. Nothing is written to content/private.
import { expect, test } from "@playwright/test";
import { openApp, watch } from "./helpers";

const STEP = "example-private-step";
// The ports of the two extra servers: the main port and the two after it (playwright.config.ts).
const MAIN = Number(process.env.STRATA_E2E_PORT) || 3112;
const PRIVATE_ON_PORT = MAIN + 1;
const PRIVATE_OFF_PORT = MAIN + 2;

test.describe("the flag is on and the file is there", () => {
  test.use({ baseURL: `http://localhost:${PRIVATE_ON_PORT}` });

  test("the step is in the architecture act, after what is new, and shows the file's items", async ({ page }) => {
    const w = watch(page);
    await openApp(page, { hash: "#architecture/scenario" });
    await expect(page.locator(".app")).toHaveAttribute("data-step", "architecture-scenario");
    // The footer says the topic has one more step than the committed script (eight, nine with the private one).
    await expect(page.locator("footer.foot")).toContainText("Scenario · 1 of 9");
    await page.evaluate(() => (window.location.hash = "#architecture/an-example-private-step"));
    await expect(page.locator(".app")).toHaveAttribute("data-step", STEP);
    const svg = page.locator(".stage-arch .dg-body svg");
    await expect(svg).toContainText("Example item one");
    await expect(svg).toContainText("Example item two");
    expect(w.errors).toEqual([]);
  });
});

test.describe("the file is there and the flag is off", () => {
  test.use({ baseURL: `http://localhost:${PRIVATE_OFF_PORT}` });

  test("there is no such step, and the server answers nothing for it", async ({ page, request }) => {
    const res = await request.get("/api/strata/private/roadmap");
    expect(res.status()).toBe(204);
    await openApp(page, { hash: "#architecture/scenario" });
    await expect(page.locator("footer.foot")).toContainText("Scenario · 1 of 8");
    await page.evaluate(() => (window.location.hash = "#architecture/an-example-private-step"));
    // The link names no step the topic shows, so the app says so and stays on the topic's first shown step.
    await expect(page.locator(".cache-toast")).toContainText("No step 'an-example-private-step' in Architecture");
    await expect(page.locator(".app")).toHaveAttribute("data-step", "architecture-scenario");
    await expect(page.locator(".app")).not.toHaveAttribute("data-step", STEP);
  });
});

test("the main server has no file: the step is not there either", async ({ page, request }) => {
  expect((await request.get("/api/strata/private/roadmap")).status()).toBe(204);
  await openApp(page, { hash: "#architecture/scenario" });
  await expect(page.locator("footer.foot")).toContainText("Scenario · 1 of 8");
});

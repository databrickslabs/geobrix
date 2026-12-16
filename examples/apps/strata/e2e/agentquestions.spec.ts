// The agent step's question chips: they render in both sizes without scrolling, a click asks, the follow-up continues its conversation, a
// question that is not in the recording is refused as any other is, and axe finds nothing in either theme.
import AxeBuilder from "@axe-core/playwright";
import { expect, test, type Page } from "@playwright/test";
import { parse } from "yaml";
import { readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { hashOf, openApp, overflows, press, THEMES, VIEWPORTS, watch } from "./helpers";

const here = path.dirname(fileURLToPath(import.meta.url));
const questions = (parse(readFileSync(path.resolve(here, "../content/explainers.yaml"), "utf8")) as Record<string, { questions: { id: string; label: string; text: string; follows?: string }[] }>)["agent-genie"].questions;
const q = (id: string) => questions.find((x) => x.id === id)!;

interface Posted {
  content: string;
  conversationId?: string;
}

/** Genie answers every question with one row, in a conversation named after the question's id; what was posted is kept. */
async function genie(page: Page): Promise<Posted[]> {
  const posted: Posted[] = [];
  await page.route("**/api/genie/default/messages", async (route) => {
    const body = JSON.parse(route.request().postData() ?? "{}") as Posted;
    posted.push(body);
    const conversationId = body.conversationId ?? `conv-${posted.length}`;
    const events = [
      { type: "message_start", conversationId, messageId: "m1", spaceId: "s1" },
      { type: "status", status: "EXECUTING_QUERY" },
      { type: "message_result", message: { status: "COMPLETED", content: "Done.", attachments: [{ query: { query: "SELECT 1 AS wells" } }, { text: { content: "Nine pads." } }] } },
      { type: "query_result", data: { manifest: { schema: { columns: [{ name: "pad" }, { name: "nearest_pipeline_m" }] } }, result: { data_array: [["chg_pad_1", "36"], ["chg_pad_2", "83"]] } } },
    ];
    await route.fulfill({ status: 200, contentType: "text/event-stream", body: events.map((e) => `data: ${JSON.stringify(e)}\n\n`).join("") });
  });
  return posted;
}

for (const vp of VIEWPORTS) {
  test(`the chips render and fit at ${vp.width}x${vp.height}: every question, no scrolling, with an answer under them`, async ({ page }) => {
    const w = watch(page);
    await page.setViewportSize(vp);
    await genie(page);
    await openApp(page, { hash: hashOf("agent-genie"), stepByStep: false });
    await expect(page.locator("button[data-question]")).toHaveCount(questions.length);
    expect(await overflows(page)).toEqual([]);
    await page.locator('button[data-question="q5"]').click();
    await expect(page.locator(".agent-table tbody tr")).toHaveCount(2);
    expect(await overflows(page)).toEqual([]);
    // The chips stay in view over the answer: the row sits above the two cards.
    const row = await page.locator(".agent-questions").boundingBox();
    const card = await page.locator(".agent-ask").boundingBox();
    expect(row!.y + row!.height).toBeLessThanOrEqual(card!.y);
    expect(w.errors, "console errors").toEqual([]);
  });
}

test("a click puts the question in the box and asks it; the follow-up waits for its question and then continues that conversation", async ({ page }) => {
  const posted = await genie(page);
  await openApp(page, { hash: hashOf("agent-genie"), stepByStep: false });
  const follow = page.locator('button[data-question="q4"]');
  await expect(follow).toBeDisabled();
  await page.locator('button[data-question="q3"]').click();
  await expect(page.locator(".agent textarea")).toHaveValue(q("q3").text);
  await expect(page.locator(".agent-table tbody tr")).toHaveCount(2);
  expect(posted).toEqual([{ content: q("q3").text }]);
  await expect(follow).toBeEnabled();
  await follow.click();
  await expect(page.locator(".agent textarea")).toHaveValue(q("q4").text);
  await expect.poll(() => posted.length).toBe(2);
  expect(posted[1]).toEqual({ content: q("q4").text, conversationId: "conv-1" });
  // A question of its own opens a conversation of its own, and the follow-up has nothing to continue until Q3 is asked again.
  await page.locator('button[data-question="q8"]').click();
  await expect.poll(() => posted.length).toBe(3);
  expect(posted[2]).toEqual({ content: q("q8").text });
  await expect(follow).toBeDisabled();
});

test("the box is still the presenter's: a question typed there is asked by the Ask button, with no chip involved", async ({ page }) => {
  const posted = await genie(page);
  await openApp(page, { hash: hashOf("agent-genie"), stepByStep: false });
  await page.locator(".agent textarea").fill("How many wells are there?");
  await page.getByRole("button", { name: "Ask", exact: true }).click();
  await expect.poll(() => posted.length).toBe(1);
  expect(posted[0]).toEqual({ content: "How many wells are there?" });
});

test("in recorded mode a question that is not in the recording (one typed in the box) is refused as any other is, and playback goes on", async ({ page }) => {
  const w = watch(page);
  await openApp(page, { hash: hashOf("agent-genie"), stepByStep: false });
  await page.locator(".agent textarea").fill("How many wells are there?");
  await page.getByRole("button", { name: "Ask", exact: true }).click();
  await expect(page.locator(".engine-error")).toContainText("Recorded mode: this question was not sent. Press R to go live.");
  // The chips come back, and the app still plays: the next step opens.
  await expect(page.locator('button[data-question="q8"]')).toBeEnabled();
  await page.keyboard.press("ArrowRight");
  await expect(page.locator(".app")).toHaveAttribute("data-step", "agent-wiring");
  expect(w.errors.filter((e) => !/409/.test(e)), "console errors").toEqual([]);
});

test("the Agents and tools step is a drawing: stepping into it and through its three parts makes no call to the app server, in recorded mode", async ({ page }) => {
  const w = watch(page);
  await openApp(page, { hash: hashOf("agent-genie"), stepByStep: true });
  await page.waitForTimeout(1500);
  const calls: string[] = [];
  page.on("request", (r) => {
    if (new URL(r.url()).pathname.startsWith("/api/")) calls.push(`${r.method()} ${new URL(r.url()).pathname}`);
  });
  await press(page, "ArrowRight");
  await expect(page.locator(".app")).toHaveAttribute("data-step", "agent-wiring");
  await expect(page.locator(".dg-body")).toHaveAttribute("data-reveal", "0");
  for (const part of ["1", "2"]) {
    await press(page, "ArrowRight");
    await expect(page.locator(".dg-body")).toHaveAttribute("data-reveal", part);
  }
  await page.waitForTimeout(1500);
  expect(calls).toEqual([]);
  expect(w.errors, "console errors").toEqual([]);
});

for (const theme of THEMES) {
  test(`axe: the agent step with its chips and an answer, ${theme} theme`, async ({ page }) => {
    await genie(page);
    await openApp(page, { theme, hash: hashOf("agent-genie"), stepByStep: false });
    await page.locator('button[data-question="q3"]').click();
    await expect(page.locator(".agent-table tbody tr")).toHaveCount(2);
    await page.waitForTimeout(800);
    const results = await new AxeBuilder({ page }).analyze();
    expect(results.violations.filter((v) => v.impact === "serious" || v.impact === "critical").map((v) => `${v.id}: ${v.nodes.slice(0, 3).map((n) => n.target.join(" ")).join(" | ")}`)).toEqual([]);
  });
}

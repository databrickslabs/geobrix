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
const explainers = (parse(readFileSync(path.resolve(here, "../content/explainers.yaml"), "utf8")) as Record<string, { questions: { id: string; label: string; text: string; follows?: string }[]; followup: { prompt: string } }>)["agent-genie"];
const questions = explainers.questions;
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

const SUGGESTED = ["Which pads are new since 2020?", "How many wells are on state land?"];

/** Genie answers with a message that has no query: only suggested questions (as the plugin streams them), or a FAILED status with its error. */
async function genieNoQuery(page: Page, mode: "suggested" | "failed"): Promise<Posted[]> {
  const posted: Posted[] = [];
  await page.route("**/api/genie/default/messages", async (route) => {
    const body = JSON.parse(route.request().postData() ?? "{}") as Posted;
    posted.push(body);
    const message =
      mode === "suggested" && posted.length === 1
        ? { messageId: "m1", conversationId: "c1", spaceId: "s1", status: "COMPLETED", content: "", attachments: [{ attachmentId: "a1", suggestedQuestions: SUGGESTED }] }
        : mode === "failed"
          ? { messageId: "m1", conversationId: "c1", spaceId: "s1", status: "FAILED", content: "", attachments: [], error: "UNEXPECTED_REPLY_PROCESS_EXCEPTION" }
          : { messageId: "m2", conversationId: "c1", spaceId: "s1", status: "COMPLETED", content: "", attachments: [{ attachmentId: "a2", query: { query: "SELECT 1 AS wells", statementId: "st1" } }] };
    const events: object[] = [
      { type: "message_start", conversationId: "c1", messageId: message.messageId, spaceId: "s1" },
      { type: "status", status: "ASKING_AI" },
      { type: "message_result", message },
    ];
    if (message.attachments.some((a) => "query" in a)) events.push({ type: "query_result", attachmentId: "a2", statementId: "st1", data: { manifest: { schema: { columns: [{ name: "wells" }] } }, result: { data_array: [["9"]] } } });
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
    await expect(page.locator(".genie-dock")).toHaveAttribute("data-state", "open");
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

const GAUGE_CHIPS = ["q1", "q5", "q8"];
const NEEDS_GAUGES = "Needs gauge readings: run the telemetry replay first";

/** A workspace with no gauge readings: the serving table of the gauges is not built, which the server says as the app's queries know it. */
async function noGaugeReadings(page: Page): Promise<void> {
  await page.route("**/api/*/query/gauges_latest_dots", (route) => route.fulfill({ status: 200, headers: { "x-strata-unavailable": "gauges_latest is not built here yet" }, body: "" }));
}

/** A workspace with no scale tier: the scale statistics are not built, so the scale chip is not shown. */
async function noScaleTier(page: Page): Promise<void> {
  await page.route("**/api/*/query/scale_stats", (route) => route.fulfill({ status: 200, headers: { "x-strata-unavailable": "the scale tables are not built here yet" }, body: "" }));
}

test("with gauge readings the panel opens with Q1, the circle round the gauge, in the box, with nothing asked", async ({ page }) => {
  const posted = await genie(page);
  await openApp(page, { hash: hashOf("agent-genie"), stepByStep: false });
  await expect(page.locator('button[data-question="q1"]')).toBeVisible();
  await expect(page.locator(".agent textarea")).toHaveValue(q("q1").text);
  await expect(page.locator(".agent textarea")).toHaveValue("Draw a 2 km circle around the falling stream gauge with the lowest latest reading, and tell me how steep, how high and how disturbed the ground around it is.");
  expect(posted).toEqual([]);
});

test("with no gauge readings but the scale tier the panel opens with Q12, the scale question", async ({ page }) => {
  const posted = await genie(page);
  await noGaugeReadings(page);
  await openApp(page, { hash: hashOf("agent-genie"), stepByStep: false });
  await expect(page.locator('button[data-question="q12"]')).toBeVisible();
  await expect(page.locator(".agent textarea")).toHaveValue(q("q12").text);
  await expect(page.locator(".agent textarea")).toHaveValue("Across Loving and Ward counties, which lease-sized cells hit the most asset classes?");
  expect(posted).toEqual([]);
});

test("with neither the readings nor the scale tier the scale chip is not shown and the panel opens with Q3, a question of the static tables", async ({ page }) => {
  const posted = await genie(page);
  await noScaleTier(page);
  await noGaugeReadings(page);
  await openApp(page, { hash: hashOf("agent-genie"), stepByStep: false });
  await expect(page.locator('button[data-question="q3"]')).toBeVisible();
  await expect(page.locator('button[data-question="q12"]')).toHaveCount(0);
  await expect(page.locator(".agent textarea")).toHaveValue(q("q3").text);
  expect(posted).toEqual([]);
});

test("typed words stay when the readings arrive: the start never overwrites them", async ({ page }) => {
  await genie(page);
  await openApp(page, { hash: hashOf("agent-genie"), stepByStep: false });
  await expect(page.locator(".agent textarea")).toHaveValue(q("q1").text);
  await page.locator(".agent textarea").fill("Which pipelines are here?");
  await page.waitForTimeout(500);
  await expect(page.locator(".agent textarea")).toHaveValue("Which pipelines are here?");
});

test("the starting question plays from the recording: Ask on the opening box answers with its rows, and nothing is refused", async ({ page }) => {
  await openApp(page, { hash: hashOf("agent-genie"), stepByStep: false });
  await expect(page.locator(".agent textarea")).toHaveValue(q("q1").text);
  await page.locator(".agent button.btn-primary").click();
  await expect(page.locator(".agent")).toHaveAttribute("data-state", "done");
  await expect(page.locator(".agent-table tbody tr")).toHaveCount(1);
  await expect(page.locator(".engine-error")).toHaveCount(0);
});

test("recorded: the lease follow-up's note is not there at the start, nor with the recorded answer of Q1 or Q3", async ({ page }) => {
  const note = page.locator(".agent-followup-note");
  await openApp(page, { hash: hashOf("agent-genie"), stepByStep: false });
  await expect(page.locator(".agent textarea")).toHaveValue(q("q1").text);
  await expect(note).toHaveCount(0);
  await page.locator('button[data-question="q3"]').click();
  await expect(page.locator(".agent")).toHaveAttribute("data-state", "done");
  await expect(page.locator(".agent-table tbody tr").first()).toBeVisible();
  await expect(page.locator(".agent-text")).toBeVisible();
  await expect(note).toHaveCount(0);
  await page.locator('button[data-question="q1"]').click();
  await expect(page.locator(".agent")).toHaveAttribute("data-state", "done");
  await expect(page.locator(".agent-table tbody tr")).toHaveCount(1);
  await expect(page.locator(".agent-text")).toBeVisible();
  await expect(note).toHaveCount(0);
});

test("the lease follow-up's note is told with its own answer only, and the next question's answer does not carry it", async ({ page }) => {
  const posted = await genie(page);
  const note = page.locator(".agent-followup-note");
  const lease = explainers.followup.prompt.replace("{lease}", "Lease A: basin floor");
  await openApp(page, { hash: hashOf("agent-genie"), stepByStep: false });
  await expect(note).toHaveCount(0);
  await page.locator("button.btn", { hasText: /Ask it for this lease/ }).click();
  await expect(page.locator(".agent textarea")).toHaveValue(lease);
  await expect(note).toHaveCount(0);
  await page.locator(".agent button.btn-primary").click();
  await expect(page.locator(".agent")).toHaveAttribute("data-state", "done");
  await expect(note).toHaveCount(1);
  await expect(note).toContainText("nine on each lease");
  expect(posted.map((p) => p.content)).toEqual([lease]);
  await page.locator('button[data-question="q3"]').click();
  await expect.poll(() => posted.length).toBe(2);
  await expect(page.locator(".agent-table tbody tr")).toHaveCount(2);
  await expect(note).toHaveCount(0);
});

test("with the recording's gauge readings the three live-gauges chips are tagged and on", async ({ page }) => {
  await genie(page);
  await openApp(page, { hash: hashOf("agent-genie"), stepByStep: false });
  for (const id of GAUGE_CHIPS) {
    const chip = page.locator(`button[data-question="${id}"]`);
    await expect(chip.locator(".agent-q-live")).toHaveText("live gauges");
    await expect(chip).toBeEnabled();
    expect(await chip.getAttribute("data-tip")).not.toContain(NEEDS_GAUGES);
  }
  await expect(page.locator(".agent-q-live")).toHaveCount(GAUGE_CHIPS.length);
});

test("with no gauge readings the three live-gauges chips are tagged, off, and say to run the replay; the others stay on", async ({ page }) => {
  const posted = await genie(page);
  await noGaugeReadings(page);
  await openApp(page, { hash: hashOf("agent-genie"), stepByStep: false });
  for (const id of GAUGE_CHIPS) {
    const chip = page.locator(`button[data-question="${id}"]`);
    await expect(chip).toBeDisabled();
    await expect(chip.locator(".agent-q-live")).toHaveText("live gauges");
    expect(await chip.getAttribute("data-tip")).toContain(NEEDS_GAUGES);
  }
  for (const id of ["q2", "q3", "q6", "q7"]) await expect(page.locator(`button[data-question="${id}"]`)).toBeEnabled();
  await page.locator('button[data-question="q3"]').click();
  await expect(page.locator(".agent-table tbody tr")).toHaveCount(2);
  expect(posted).toEqual([{ content: q("q3").text }]);
});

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
    // The Genie step is a map step now: its ground's tiles are read from the archive while it is in view, and are no query.
    const u = new URL(r.url());
    if (u.pathname.startsWith("/api/") && !u.pathname.startsWith("/api/pmtiles/")) calls.push(`${r.method()} ${u.pathname}`);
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

test("a message with no query says so, offers Genie's suggestions as chips that ask, and puts nothing on the map", async ({ page }) => {
  const w = watch(page);
  const posted = await genieNoQuery(page, "suggested");
  await openApp(page, { hash: hashOf("agent-genie"), stepByStep: false });
  await page.locator('button[data-question="q5"]').click();
  await expect(page.locator(".agent-result")).toContainText("Genie did not write a query for this question.");
  await expect(page.locator(".agent-result")).not.toContainText("No rows");
  await expect(page.locator(".agent-table")).toHaveCount(0);
  await expect(page.locator(".agent-places")).toHaveCount(0);
  expect((await page.locator(".map-surface").first().getAttribute("data-answer-places")) ?? "").toBe("");
  const chips = page.locator("button[data-suggested]");
  await expect(chips).toHaveText(SUGGESTED);
  expect(await overflows(page)).toEqual([]);
  await chips.nth(0).click();
  await expect.poll(() => posted.length).toBe(2);
  expect(posted[1]).toEqual({ content: SUGGESTED[0] });
  await expect(page.locator(".agent-table tbody tr")).toHaveCount(1);
  expect(w.errors, "console errors").toEqual([]);
});

test("a message that FAILED names its code, with no table and no 'No rows'", async ({ page }) => {
  await genieNoQuery(page, "failed");
  await openApp(page, { hash: hashOf("agent-genie"), stepByStep: false });
  await page.locator('button[data-question="q5"]').click();
  await expect(page.locator(".engine-error")).toHaveText("Genie could not answer (UNEXPECTED_REPLY_PROCESS_EXCEPTION). Ask again, or try another question.");
  await expect(page.locator(".agent-result")).not.toContainText("No rows");
  await expect(page.locator(".agent-places")).toHaveCount(0);
  expect((await page.locator(".map-surface").first().getAttribute("data-answer-places")) ?? "").toBe("");
});

/** Genie holds its answer until the test lets it go (`release`); the browser's clock is the test's, so a 140 s wait takes no time. */
async function genieHeld(page: Page): Promise<{ release: () => void; posted: Posted[] }> {
  const posted: Posted[] = [];
  let release: () => void = () => undefined;
  const gate = new Promise<void>((r) => (release = r));
  await page.route("**/api/genie/default/messages", async (route) => {
    posted.push(JSON.parse(route.request().postData() ?? "{}") as Posted);
    await gate;
    const events = [
      { type: "message_start", conversationId: "slow-1", messageId: "m1", spaceId: "s1" },
      { type: "message_result", message: { status: "COMPLETED", content: "Done.", attachments: [{ query: { query: "SELECT 1 AS wells" } }, { text: { content: "Nine pads." } }] } },
      { type: "query_result", data: { manifest: { schema: { columns: [{ name: "pad" }] } }, result: { data_array: [["chg_pad_1"], ["chg_pad_2"]] } } },
    ];
    // The page may have given up by now (the 300 s stop): the answer then has nowhere to go.
    await route.fulfill({ status: 200, contentType: "text/event-stream", body: events.map((e) => `data: ${JSON.stringify(e)}\n\n`).join("") }).catch(() => undefined);
  });
  return { release, posted };
}

test("while Genie is slow the dock counts the seconds, and an answer that comes at 140 s is still shown", async ({ page }) => {
  const w = watch(page);
  await page.clock.install();
  const { release } = await genieHeld(page);
  await openApp(page, { hash: hashOf("agent-genie"), stepByStep: false });
  await page.locator('button[data-question="q5"]').click();
  const note = page.locator(".agent-ask p[role=status]");
  await expect(note).toHaveText(/^Sending the question… \d+ s$/);
  await page.clock.fastForward(42_000);
  await expect(note).toHaveText(/^Sending the question… (4[2-9]|5\d) s$/);
  // Past the 120 s at which the plugin used to give up: the question is still out, and the chips stay off.
  await page.clock.fastForward(98_000);
  await expect(note).toHaveText(/^Sending the question… (1[4-9]\d) s$/);
  await expect(page.locator("button[data-question]").first()).toBeDisabled();
  await expect(page.locator(".engine-error")).toHaveCount(0);
  release();
  await expect(page.locator(".agent-table tbody tr")).toHaveCount(2);
  await expect(note).toHaveCount(0);
  await expect(page.locator(".engine-error")).toHaveCount(0);
  expect(w.errors, "console errors").toEqual([]);
});

test("a Genie that never answers ends at 180 s with the honest TIMEOUT message, and the chips come back", async ({ page }) => {
  await page.clock.install();
  await genieHeld(page);
  await openApp(page, { hash: hashOf("agent-genie"), stepByStep: false });
  await page.locator('button[data-question="q5"]').click();
  await expect(page.locator(".agent-ask p[role=status]")).toBeVisible();
  await page.clock.fastForward(179_000);
  await expect(page.locator(".engine-error")).toHaveCount(0);
  await page.clock.fastForward(2_000);
  await expect(page.locator(".engine-error")).toHaveText("Genie did not answer in 3 min. Ask again, or press R for the recorded answer.");
  await expect(page.locator('button[data-question="q8"]')).toBeEnabled();
});

for (const theme of THEMES) {
  test(`axe: the agent step with no query and Genie's suggestions, ${theme} theme`, async ({ page }) => {
    await genieNoQuery(page, "suggested");
    await openApp(page, { theme, hash: hashOf("agent-genie"), stepByStep: false });
    await page.locator('button[data-question="q5"]').click();
    await expect(page.locator("button[data-suggested]")).toHaveCount(SUGGESTED.length);
    await page.waitForTimeout(800);
    const results = await new AxeBuilder({ page }).analyze();
    expect(results.violations.filter((v) => v.impact === "serious" || v.impact === "critical").map((v) => `${v.id}: ${v.nodes.slice(0, 3).map((n) => n.target.join(" ")).join(" | ")}`)).toEqual([]);
  });

  test(`axe: the agent step after a FAILED message, ${theme} theme`, async ({ page }) => {
    await genieNoQuery(page, "failed");
    await openApp(page, { theme, hash: hashOf("agent-genie"), stepByStep: false });
    await page.locator('button[data-question="q5"]').click();
    await expect(page.locator(".engine-error")).toContainText("Genie could not answer");
    await page.waitForTimeout(800);
    const results = await new AxeBuilder({ page }).analyze();
    expect(results.violations.filter((v) => v.impact === "serious" || v.impact === "critical").map((v) => `${v.id}: ${v.nodes.slice(0, 3).map((n) => n.target.join(" ")).join(" | ")}`)).toEqual([]);
  });

  test(`axe: the agent step with the gauge chips off, ${theme} theme`, async ({ page }) => {
    await genie(page);
    await noGaugeReadings(page);
    await openApp(page, { theme, hash: hashOf("agent-genie"), stepByStep: false });
    await expect(page.locator('button[data-question="q8"]')).toBeDisabled();
    await page.waitForTimeout(800);
    const results = await new AxeBuilder({ page }).analyze();
    expect(results.violations.filter((v) => v.impact === "serious" || v.impact === "critical").map((v) => `${v.id}: ${v.nodes.slice(0, 3).map((n) => n.target.join(" ")).join(" | ")}`)).toEqual([]);
  });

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

// The Architecture tab opens one click further: at the stage that shows the engines (the ingest and ETL, the analytics, the transactions, with their flows).
import { expect, test } from "@playwright/test";
import { openApp, press } from "./helpers";

test("the overview opens at its second stage, with the engines and their flows on the stage, and the base stage is not visited", async ({ page }) => {
  await openApp(page, { hash: "#architecture/0" });
  const body = page.locator(".stage-arch .dg-body");
  await expect(body).toHaveAttribute("data-reveal", "1");
  for (const words of ["Ingest · spatial ETL", "Real-time + batch analytics", "Transactions"]) await expect(page.locator(".stage-arch").getByText(words, { exact: true })).toBeVisible();
  // It builds on through its last stage, then leaves; and Back from its opening stage has nothing before it.
  await press(page, "ArrowRight");
  await expect(body).toHaveAttribute("data-reveal", "2");
  await press(page, "ArrowRight");
  await expect(body).toHaveAttribute("data-reveal", "3");
  await press(page, "ArrowRight");
  await expect(page.locator(".app")).toHaveAttribute("data-step", "architecture-serving");
  // Back returns to the last stage of the overview, then down to its opening stage, and no further.
  await press(page, "ArrowLeft");
  await expect(page.locator(".app")).toHaveAttribute("data-step", "architecture-overview");
  await expect(body).toHaveAttribute("data-reveal", "3");
  await press(page, "ArrowLeft");
  await press(page, "ArrowLeft");
  await expect(body).toHaveAttribute("data-reveal", "1");
  // (Nothing is before the first step, so this press changes nothing: it is not waited on.)
  await page.keyboard.press("ArrowLeft");
  await page.waitForTimeout(600);
  await expect(body).toHaveAttribute("data-reveal", "1");
  await expect(page.locator(".app")).toHaveAttribute("data-step", "architecture-overview");
});

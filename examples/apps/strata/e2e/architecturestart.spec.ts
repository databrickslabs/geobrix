// The Architecture tab opens one click further: at the stage that shows the engines (the ingest and ETL, the analytics, the transactions, with their flows).
import { expect, test } from "@playwright/test";
import { hashOf, openApp, press } from "./helpers";

test("the overview opens at its second stage, with the engines and their flows on the stage, and the base stage is not visited", async ({ page }) => {
  await openApp(page, { hash: hashOf("architecture-overview") });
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
  // The step before it is the scenario: Back from the opening stage goes there.
  await press(page, "ArrowLeft");
  await expect(page.locator(".app")).toHaveAttribute("data-step", "architecture-scenario");
});

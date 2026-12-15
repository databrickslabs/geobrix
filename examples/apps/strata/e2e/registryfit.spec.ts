// The registry step (Registration, step 2): the Lakehouse tables with the sources under each. All 11 sources of the live registry are on the
// screen at the two window sizes of the talk, in both themes, with nothing cut off, no sideways scroll and no scroll inside the card.
import { expect, test } from "@playwright/test";
import { openApp, THEMES, watch } from "./helpers";

const SIZES = [
  [1280, 720],
  [1920, 1080],
] as const;

for (const [width, height] of SIZES) {
  for (const theme of THEMES) {
    test(`the registry's tables and their sources fit the stage at ${width}x${height}, ${theme}`, async ({ page }) => {
      const w = watch(page);
      await page.setViewportSize({ width, height });
      // Not recorded: the fixture server answers with the 11 rows of fixtures/queries/registry.json (the recording the other specs play has fewer).
      await openApp(page, { theme, hash: "#registration/registry", recorded: false });
      await expect(page.locator(".app")).toHaveAttribute("data-step", "reg-registry");
      const table = page.locator(".registry table");
      await expect(table.locator("tbody.table-group")).toHaveCount(6);
      await expect(table.locator("tbody tr:not(.group-head)")).toHaveCount(11);

      const m = await page.evaluate(() => {
        const wrap = document.querySelector<HTMLElement>(".registry .table-wrap")!;
        const body = document.querySelector<HTMLElement>(".stage-panel .panel-body")!;
        const stage = document.querySelector<HTMLElement>(".stage-panel")!;
        const card = document.querySelector<HTMLElement>(".registry")!.getBoundingClientRect();
        const foot = document.querySelector("footer.foot")!.getBoundingClientRect();
        const cut = [...document.querySelectorAll<HTMLElement>(".registry th, .registry td")]
          .filter((c) => !c.classList.contains("fixes") && c.scrollWidth > c.clientWidth + 1)
          .map((c) => (c.textContent ?? "").slice(0, 24));
        return {
          wrapX: wrap.scrollWidth - wrap.clientWidth,
          wrapY: wrap.scrollHeight - wrap.clientHeight,
          bodyY: body.scrollHeight - body.clientHeight,
          stageY: stage.scrollHeight - stage.clientHeight,
          docY: document.documentElement.scrollHeight - window.innerHeight,
          pastFooter: card.bottom - foot.top,
          cut,
        };
      });
      expect(m.wrapX, "no sideways scroll in the table").toBeLessThanOrEqual(0);
      expect(m.wrapY, "no scroll inside the table's card").toBeLessThanOrEqual(0);
      expect(m.bodyY, "the panel body does not scroll").toBeLessThanOrEqual(0);
      expect(m.stageY, "the stage does not scroll").toBeLessThanOrEqual(0);
      expect(m.docY, "the page does not scroll").toBeLessThanOrEqual(0);
      expect(m.pastFooter, "the card ends above the footer").toBeLessThanOrEqual(0);
      expect(m.cut, "no cell's text is cut off (the fixes cell may end in an ellipsis)").toEqual([]);

      // The complex polygon keeps its emphasis.
      await expect(table.locator("tr.is-complex")).toHaveCount(1);
      await expect(table.locator("tr.is-complex .badge-complex")).toHaveText("complex");
      // Each table says where it came from, and the card says each was generated from its as-provided formats.
      await expect(table.locator("th[scope=rowgroup]").first()).toContainText("5 sources");
      await expect(page.locator(".registry .panel-note")).toContainText("as-provided formats");
      expect(w.errors, "no console errors").toEqual([]);
    });
  }
}

test("the registry is a real table: every body row starts with a row header, and the scroll region can be tabbed to", async ({ page }) => {
  await openApp(page, { hash: "#registration/registry", recorded: false });
  const bad = await page.evaluate(() =>
    [...document.querySelectorAll(".registry tbody tr")].filter((tr) => {
      const first = tr.firstElementChild as HTMLElement;
      return first.tagName !== "TH" || !["row", "rowgroup"].includes(first.getAttribute("scope") ?? "");
    }).length,
  );
  expect(bad).toBe(0);
  await expect(page.locator(".registry .table-wrap")).toHaveAttribute("tabindex", "0");
  await page.locator(".registry .table-wrap").focus();
  await expect(page.locator(".registry .table-wrap")).toBeFocused();
});

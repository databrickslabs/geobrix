// The under-the-hood sheet: every card of every step, in both themes at both sizes. Nothing wraps inside a fact, nothing scrolls
// but the code, nothing runs off the sheet; it slides in over the stage; Escape closes it and the focus goes back to the marker.
import AxeBuilder from "@axe-core/playwright";
import { expect, test, type Page } from "@playwright/test";
import { openApp, ready, steps as scriptSteps, THEMES, VIEWPORTS } from "./helpers";

const sheet = (page: Page) => page.locator("dialog.hood-sheet");

/** The step's position in its act, for the hash. */
const all = (() => {
  const byAct: Record<string, number> = {};
  return scriptSteps().map((s) => {
    const i = byAct[s.act] ?? 0;
    byAct[s.act] = i + 1;
    return { ...s, hash: `#${s.act}/${i}` };
  });
})();

async function settled(page: Page) {
  await page.evaluate(() => Promise.all((document.querySelector("dialog.hood-sheet")?.getAnimations() ?? []).map((a) => a.finished.catch(() => undefined))));
}

/** What is wrong with the card on show, as sentences (empty when nothing is). */
async function problems(page: Page, where: string): Promise<string[]> {
  return page.evaluate((where) => {
    const out: string[] = [];
    const dlg = document.querySelector("dialog.hood-sheet") as HTMLElement;
    const box = dlg.getBoundingClientRect();
    const sheetEl = dlg.querySelector(".sheet") as HTMLElement;
    if (box.right > innerWidth + 1 || box.bottom > innerHeight + 1 || box.top < -1) out.push(`${where}: the sheet is not inside the window`);
    // Nothing but the code scrolls: every element that overflows is a code block.
    for (const el of [dlg, ...dlg.querySelectorAll<HTMLElement>("*")]) {
      const scrolls = el.scrollHeight > el.clientHeight + 1 || el.scrollWidth > el.clientWidth + 1;
      if (scrolls && !el.matches("pre.code") && getComputedStyle(el).display !== "inline") out.push(`${where}: ${el.tagName.toLowerCase()}.${el.className} overflows (${el.scrollWidth}x${el.scrollHeight} in ${el.clientWidth}x${el.clientHeight})`);
    }
    // Everything sits inside the sheet's padding: the last thing on it ends above its bottom edge.
    const sb = sheetEl.getBoundingClientRect();
    for (const el of sheetEl.querySelectorAll<HTMLElement>(".sheet-card > *, .sheet-top, .hood-list")) {
      const r = el.getBoundingClientRect();
      if (r.height > 0 && (r.bottom > sb.bottom - 20 || r.right > sb.right - 20 || r.left < sb.left + 20)) out.push(`${where}: ${el.className} reaches the sheet's edge`);
    }
    // A fact is one line, whole: its value and label sit on one row and none of it is cut off.
    const tiles = !!dlg.querySelector(".sheet-card.no-code") && innerWidth >= 1800;
    for (const f of tiles ? [] : [...dlg.querySelectorAll<HTMLElement>(".fact")]) {
      const b = f.querySelector("b")!.getBoundingClientRect();
      const s = f.querySelector("span")!;
      const sr = s.getBoundingClientRect();
      const lineH = parseFloat(getComputedStyle(s).lineHeight) || sr.height;
      if (s.scrollWidth > s.clientWidth + 1) out.push(`${where}: the fact "${f.textContent}" is cut off`);
      if (sr.height > lineH * 1.5 || Math.abs(sr.top + sr.height / 2 - (b.top + b.height / 2)) > b.height) out.push(`${where}: the fact "${f.textContent}" wraps`);
      if (f.scrollWidth > f.clientWidth + 1) out.push(`${where}: the fact "${f.textContent}" overflows its tile`);
    }
    // The headline takes at most two lines; the code, when there is any, has room to read.
    const h = dlg.querySelector<HTMLElement>(".hood-entry-title")!;
    if (h.getBoundingClientRect().height > parseFloat(getComputedStyle(h).fontSize) * 1.12 * 2 + 2) out.push(`${where}: the headline takes more than two lines`);
    const pres = [...dlg.querySelectorAll<HTMLElement>("pre.code")];
    // (A short snippet is as tall as it is; one that is cut off has room for at least a few lines.)
    if (pres.length === 1 && pres[0].scrollHeight > pres[0].clientHeight + 1 && pres[0].getBoundingClientRect().height < 110) out.push(`${where}: the code has only ${Math.round(pres[0].getBoundingClientRect().height)} px`);
    // A long line scrolls sideways in its block, and the bar is there to see (a styled, always-on one: 12 px).
    for (const pre of pres) {
      if (pre.scrollWidth > pre.clientWidth + 1) {
        if (getComputedStyle(pre).overflowX !== "auto" && getComputedStyle(pre).overflowX !== "scroll") out.push(`${where}: a long line of code is cut off, with no way to scroll to it`);
        if (getComputedStyle(pre, "::-webkit-scrollbar").height !== "12px") out.push(`${where}: the sideways scrollbar of the code is not the always-visible one`);
      }
    }
    // No sparse sheet on a projector: no gap between two things on the card is more than a fifth of the sheet.
    if (innerWidth >= 1800) {
      const card = dlg.querySelector<HTMLElement>(".sheet-card")!;
      const kids = [...card.children].map((c) => c.getBoundingClientRect()).filter((r) => r.height > 0).sort((a, b) => a.top - b.top);
      for (let i = 1; i < kids.length; i++) {
        const gap = kids[i].top - kids[i - 1].bottom;
        if (gap > box.height * 0.2) out.push(`${where}: a gap of ${Math.round(gap)} px on the sheet (${Math.round((100 * gap) / box.height)}%)`);
      }
      const last = kids[kids.length - 1];
      if (last && sb.bottom - last.bottom > box.height * 0.2) out.push(`${where}: the card ends ${Math.round(sb.bottom - last.bottom)} px above the bottom of the sheet`);
    }
    // A bullet list is not part of a card: the only lists are the tabs and the facts.
    for (const li of dlg.querySelectorAll("li")) if (!li.closest(".hood-list") && !li.classList.contains("fact")) out.push(`${where}: a list item "${li.textContent}"`);
    return out;
  }, where);
}

for (const viewport of VIEWPORTS) {
  for (const theme of THEMES) {
    test(`every card of every step fits the sheet: ${theme} theme at ${viewport.width}x${viewport.height}`, async ({ page }) => {
      test.setTimeout(480_000);
      await page.setViewportSize(viewport);
      await openApp(page, { theme, hash: "#basin/0" });
      const seen: string[] = [];
      for (const s of all) {
        await page.evaluate((h) => (window.location.hash = h), s.hash);
        await expect(page.locator(".app")).toHaveAttribute("data-step", s.id);
        await ready(page);
        await page.keyboard.press("u");
        await expect(sheet(page)).toBeVisible();
        await settled(page);
        const width = (await sheet(page).boundingBox())!.width;
        // 40% of the window, at least 520 px and at most 720; on a projector (1800 and up) 44%, at least 780 and at most 900.
        const want = viewport.width >= 1800 ? Math.min(900, Math.max(780, viewport.width * 0.44)) : Math.min(720, Math.max(520, viewport.width * 0.4));
        expect(Math.round(width), `${s.id} sheet width`).toBe(Math.round(want));
        const tabs = sheet(page).locator(".hood-item");
        const n = await tabs.count();
        for (let i = 0; i < Math.max(n, 1); i++) {
          if (n) await tabs.nth(i).click();
          const name = n ? ((await tabs.nth(i).textContent()) ?? "") : "This step";
          const where = `${s.id} / ${name}`;
          expect(await problems(page, where), where).toEqual([]);
          seen.push(where);
          if (viewport.width === 1280) {
            const results = await new AxeBuilder({ page }).include("dialog.hood-sheet").analyze();
            const bad = results.violations.filter((v) => v.impact === "serious" || v.impact === "critical");
            expect(bad.map((v) => `${v.id}: ${v.nodes.slice(0, 2).map((x) => x.target.join(" ")).join(" | ")}`), `axe: ${where}`).toEqual([]);
          }
        }
        await page.keyboard.press("Escape");
        await expect(sheet(page)).toBeHidden();
      }
      // Every step has its card, and the components of the raster steps and the engines have theirs.
      expect(seen.length).toBeGreaterThanOrEqual(all.length + 13);
    });
  }
}

test("Escape closes the sheet and the focus goes back to the marker that opened it", async ({ page }) => {
  await openApp(page, { hash: "#raster/0" });
  const marker = page.locator('.hood-mark[data-target-of="operate"]');
  await marker.focus();
  await page.keyboard.press("Enter");
  await expect(sheet(page)).toBeVisible();
  await expect(sheet(page).locator(".hood-entry-title")).toBeFocused();
  await page.keyboard.press("Escape");
  await expect(sheet(page)).toBeHidden();
  await expect(marker).toBeFocused();
  // A panel figure's marker too.
  await page.evaluate(() => (window.location.hash = "#raster/2"));
  await ready(page);
  const m = page.locator(".stat").first().locator(".hood-mark");
  await m.focus();
  await page.keyboard.press("Enter");
  await expect(sheet(page)).toBeVisible();
  await page.keyboard.press("Escape");
  await expect(m).toBeFocused();
});

test("the sheet slides in over the stage in about 200 ms, and does not move under reduced motion", async ({ page }) => {
  await openApp(page, { hash: "#raster/0" });
  await page.keyboard.press("u");
  await expect(sheet(page)).toBeVisible();
  const anim = await sheet(page).evaluate((d) => {
    const cs = getComputedStyle(d);
    return { name: cs.animationName, ms: parseFloat(cs.animationDuration) * 1000 };
  });
  expect(anim.name).toBe("sheet-in");
  expect(anim.ms).toBe(200);
  await page.keyboard.press("Escape");
  await page.emulateMedia({ reducedMotion: "reduce" });
  await page.keyboard.press("u");
  await expect(sheet(page)).toBeVisible();
  expect(await sheet(page).evaluate((d) => getComputedStyle(d).animationName)).toBe("none");
  expect(await sheet(page).evaluate((d) => getComputedStyle(d, "::backdrop").animationName)).toBe("none");
});

test("the two sides of the line are told apart by colour, in both themes", async ({ page }) => {
  for (const theme of THEMES) {
    await openApp(page, { theme, hash: "#raster/0" });
    await page.keyboard.press("u");
    await expect(sheet(page)).toBeVisible();
    await settled(page);
    const colour = async (tab: string) => {
      await sheet(page).getByRole("button", { name: tab, exact: true }).click();
      return sheet(page).locator(".side-badge").evaluate((el) => ({ side: el.getAttribute("data-side"), colour: getComputedStyle(el).color }));
    };
    const gb = await colour("Operate");
    const db = await colour("Table");
    expect(gb.side).toBe("geobrix");
    expect(db.side).toBe("databricks");
    expect(gb.colour).not.toBe(db.colour);
    await page.keyboard.press("Escape");
    await page.reload();
  }
});

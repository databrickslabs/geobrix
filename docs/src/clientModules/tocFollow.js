/**
 * Keep the right-hand table of contents useful on long pages.
 *
 * Docusaurus already makes the table of contents sticky and marks the heading being read
 * (`table-of-contents__link--active`). On a long page the list is many times taller than its panel, and the panel has
 * its own scroll that never follows the reader, so the marked entry is usually out of sight. This module:
 *
 * - scrolls the panel (only the panel) just enough to bring the active entry back into view when it leaves it, placing
 *   it about a third of the way down; it pauses for a moment after the reader scrolls or clicks in the panel, so it
 *   never fights them;
 * - marks the active entry's parent sections (`gbx-toc-active-parent`), so a deep entry shows the section it is in.
 *
 * The look of the active entry and its parents lives in custom.css. Nothing changes on a page whose list fits.
 */

const ACTIVE = 'table-of-contents__link--active';
const PARENT = 'gbx-toc-active-parent';
const PAUSE_MS = 2500; // after the reader scrolls or clicks in the panel
const EDGE_PX = 32; // how close to the panel's edge an entry may get before the panel follows

let pausedUntil = 0;
let observer = null;
let frame = 0;
let watched = null;

function panelOf(toc) {
  // the scrolling column around the list (its class carries a build hash), else the list itself
  return toc.closest('[class*="tableOfContents"]') || toc;
}

/**
 * Mark the active entry's parent sections. Only links whose state changes are touched: a class write inside the
 * observed list would otherwise wake the observer again on the next frame, forever.
 */
function markParents(toc, active) {
  const want = new Set();
  if (active) {
    const li = active.closest('li');
    let ul = li ? li.parentElement : null;
    while (ul && ul !== toc) {
      const parentLi = ul.closest('li');
      if (!parentLi || !toc.contains(parentLi)) break;
      const link = parentLi.querySelector(':scope > a');
      if (link && link !== active) want.add(link);
      ul = parentLi.parentElement;
    }
  }
  toc.querySelectorAll(`.${PARENT}`).forEach((a) => {
    if (!want.has(a)) a.classList.remove(PARENT);
  });
  want.forEach((a) => {
    if (!a.classList.contains(PARENT)) a.classList.add(PARENT);
  });
}

function follow(panel, active) {
  if (!active || Date.now() < pausedUntil) return;
  if (panel.scrollHeight <= panel.clientHeight) return; // the list fits
  const a = active.getBoundingClientRect();
  const p = panel.getBoundingClientRect();
  if (a.top < p.top + EDGE_PX || a.bottom > p.bottom - EDGE_PX) {
    panel.scrollTop += a.top - p.top - p.height / 3;
  }
}

let lastActive = null;

function update() {
  frame = 0;
  const toc = document.querySelector('.table-of-contents');
  if (!toc) return;
  const active = toc.querySelector(`.${ACTIVE}`);
  if (active === lastActive) return; // nothing to do: also ends the observer's wake-ups on our own class writes
  lastActive = active;
  markParents(toc, active);
  follow(panelOf(toc), active);
}

function schedule() {
  if (!frame) frame = window.requestAnimationFrame(update);
}

function pause() {
  pausedUntil = Date.now() + PAUSE_MS;
}

function attach() {
  const toc = document.querySelector('.table-of-contents');
  if (!toc || toc === watched) {
    schedule();
    return;
  }
  if (observer) observer.disconnect();
  watched = toc;
  const panel = panelOf(toc);
  observer = new MutationObserver(schedule);
  observer.observe(toc, {subtree: true, attributes: true, attributeFilter: ['class']});
  ['wheel', 'touchstart', 'pointerdown', 'keydown'].forEach((type) =>
    panel.addEventListener(type, pause, {passive: true}),
  );
  schedule();
}

if (typeof window !== 'undefined' && typeof document !== 'undefined') {
  if (document.readyState === 'complete') attach();
  else window.addEventListener('load', attach, {once: true});
}

export function onRouteDidUpdate() {
  if (typeof window === 'undefined') return;
  // the new page renders its own list; attach after it mounts
  window.setTimeout(attach, 0);
}

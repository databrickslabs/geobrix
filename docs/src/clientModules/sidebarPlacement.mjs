/**
 * Where the docs sidebar should scroll so the active entry is in view. Pure, so a node test can check it
 * (docs/tests/sidebar/placement.test.mjs); sidebarFollow.js measures the page and calls it.
 */

const EDGE_PX = 16; // an entry closer than this to an edge of the sidebar counts as cut off

/**
 * @param {{item: {top: number, bottom: number}, box: {top: number, bottom: number}, scrollTop: number,
 *          scrollHeight: number, clientHeight: number}} m viewport rectangles of the entry and the sidebar's
 *          scroll container, and that container's scroll state
 * @returns {number | null} the scrollTop to set, or null when the sidebar should stay where it is
 */
export function sidebarScrollTarget({item, box, scrollTop, scrollHeight, clientHeight}) {
  const max = scrollHeight - clientHeight;
  if (clientHeight <= 0 || max <= 0) return null; // hidden, or the whole list fits
  if (item.top >= box.top + EDGE_PX && item.bottom <= box.bottom - EDGE_PX) return null; // in view
  const wanted = scrollTop + (item.top - box.top) - (box.bottom - box.top) / 3;
  const target = Math.min(Math.max(Math.round(wanted), 0), max);
  return target === Math.round(scrollTop) ? null : target;
}

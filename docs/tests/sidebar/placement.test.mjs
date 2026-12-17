// Where the sidebar scrolls to so the active entry is in view: it must leave an entry that is already visible alone.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { sidebarScrollTarget } from '../../src/clientModules/sidebarPlacement.mjs';

// A 840 px tall sidebar from y=60 to y=900, holding 2500 px of entries.
const box = { top: 60, bottom: 900 };
const base = { box, scrollTop: 0, scrollHeight: 2500, clientHeight: 840 };
const at = (top, extra = {}) => ({ ...base, item: { top, bottom: top + 28 }, ...extra });

test('an entry in view is left alone', () => {
  assert.equal(sidebarScrollTarget(at(500)), null);
  assert.equal(sidebarScrollTarget(at(80)), null);
  assert.equal(sidebarScrollTarget(at(850)), null);
});

test('an entry below the fold moves to about a third of the way down', () => {
  // item at 1544 is 1484 px into the list; a third of 840 is 280
  assert.equal(sidebarScrollTarget(at(1544)), 1544 - 60 - 280);
});

test('an entry above the visible area, in a scrolled sidebar, scrolls back up to a third of the way down', () => {
  // scrolled 860 px: an entry at y=20 is 40 px above the top edge
  assert.equal(sidebarScrollTarget(at(20, { scrollTop: 860 })), 860 + (20 - 60) - 280);
});

test('an entry cut off by an edge counts as out of view', () => {
  assert.notEqual(sidebarScrollTarget(at(875)), null);
  assert.notEqual(sidebarScrollTarget(at(61 - 30, { scrollTop: 100 })), null);
});

test('the target stays inside the scrollable range', () => {
  assert.equal(sidebarScrollTarget(at(1544, { scrollHeight: 1700 })), 1700 - 840);
  assert.equal(sidebarScrollTarget(at(1544, { scrollHeight: 1300 })), 1300 - 840);
  assert.equal(sidebarScrollTarget(at(-40, { scrollTop: 100 })), 0);
});

test('a sidebar that fits, or is hidden, needs no scroll', () => {
  assert.equal(sidebarScrollTarget(at(1544, { scrollHeight: 840 })), null);
  assert.equal(sidebarScrollTarget({ ...at(1544), clientHeight: 0 }), null);
});

test('an entry already where the target would put it does not move the sidebar', () => {
  assert.equal(sidebarScrollTarget(at(1544, { scrollHeight: 1300, scrollTop: 460 })), null);
});

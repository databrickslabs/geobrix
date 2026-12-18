// The top-edge check of the Strata cards: it groups the cards by grid row, so a card off its row's edge fails at any distance.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { offTopEdge, rowsOf } from '../../scripts/strata-layout.mjs';

const card = (top, h = 300) => ({ top, bottom: top + h });

test('cards in two aligned rows are all on their row edge', () => {
  const boxes = [card(100), card(100), card(100), card(416), card(416), card(416)];
  assert.equal(rowsOf(boxes).length, 2);
  assert.deepEqual(offTopEdge(boxes), []);
});

test('a card a pixel off still counts as aligned, one 4 px off does not', () => {
  assert.deepEqual(offTopEdge([card(100), card(101), card(100)]), []);
  assert.deepEqual(offTopEdge([card(100), card(104), card(100)]), [1]);
});

test('a card 12 px or more off its row fails too, and the next row is not mistaken for it', () => {
  assert.deepEqual(offTopEdge([card(100), card(112), card(100), card(416), card(416)]), [1]);
  assert.deepEqual(offTopEdge([card(100), card(100), card(140), card(416), card(416), card(416)]), [2]);
});

test('a single card or no card is aligned', () => {
  assert.deepEqual(offTopEdge([card(50)]), []);
  assert.deepEqual(offTopEdge([]), []);
});

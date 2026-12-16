// Layout checks of the Strata page that do not need a browser: given the boxes of the cards, find the cards that sit off their row's top edge.

/** Group boxes ({ top, bottom }) into grid rows: a box starts a new row when it begins at or below the lowest bottom of the row so far. */
export function rowsOf(boxes) {
  const sorted = boxes.map((b, i) => ({ ...b, i })).sort((a, b) => a.top - b.top || a.i - b.i);
  const rows = [];
  for (const b of sorted) {
    const row = rows[rows.length - 1];
    if (row && b.top < Math.min(...row.map((x) => x.bottom))) row.push(b);
    else rows.push([b]);
  }
  return rows;
}

/** The indexes of the boxes that sit more than `tolerance` px below the highest top of their row, so a card 12 px or 40 px off both count. */
export function offTopEdge(boxes, tolerance = 1) {
  return rowsOf(boxes).flatMap((row) => {
    const top = Math.min(...row.map((b) => b.top));
    return row.filter((b) => b.top - top > tolerance).map((b) => b.i);
  });
}

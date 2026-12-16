// The geometry of the card zoom: the hover preview's size and place, whether it is worth showing, and the lightbox's fit.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { PREVIEW_SHARE, lightboxFit, previewPlace, previewSize, stepIndex, worthPreview } from '../../src/components/strata/zoomGeometry.mjs';

const vp = { width: 1280, height: 900 };

test('the preview is half the content width, at the media aspect ratio', () => {
  assert.equal(PREVIEW_SHARE, 0.5);
  assert.deepEqual(previewSize({ contentWidth: 980, aspect: 16 / 9, viewport: vp }), { width: 490, height: 275.625 });
});

test('a preview taller than the viewport shrinks to fit it, keeping the aspect ratio', () => {
  const s = previewSize({ contentWidth: 980, aspect: 16 / 9, viewport: { width: 1280, height: 200 } });
  assert.equal(s.height, 200 - 16);
  assert.ok(Math.abs(s.width / s.height - 16 / 9) < 1e-9);
});

test('a preview is centred on its card picture', () => {
  const at = previewPlace({ anchor: { left: 400, top: 300, width: 300, height: 170 }, size: { width: 490, height: 276 }, viewport: vp });
  assert.deepEqual(at, { left: 400 + 150 - 245, top: 300 + 85 - 138 });
});

test('a preview near an edge is clamped inside the viewport, with a margin', () => {
  const size = { width: 490, height: 276 };
  assert.deepEqual(previewPlace({ anchor: { left: 0, top: 0, width: 300, height: 170 }, size, viewport: vp }), { left: 8, top: 8 });
  const far = previewPlace({ anchor: { left: 1000, top: 800, width: 300, height: 170 }, size, viewport: vp });
  assert.deepEqual(far, { left: 1280 - 8 - 490, top: 900 - 8 - 276 });
});

test('the preview is worth showing only when it is clearly larger than the picture', () => {
  assert.equal(worthPreview({ previewWidth: 490, anchorWidth: 341 }), true);
  assert.equal(worthPreview({ previewWidth: 351, anchorWidth: 341 }), false);
  assert.equal(worthPreview({ previewWidth: 179, anchorWidth: 356 }), false);
});

test('the lightbox shows the media at its own size, never larger', () => {
  assert.deepEqual(lightboxFit({ natural: { width: 1920, height: 1080 }, stage: { width: 3000, height: 2000 } }), { width: 1920, height: 1080 });
});

test('the lightbox shrinks the media to the stage by whichever side is tight', () => {
  assert.deepEqual(lightboxFit({ natural: { width: 1920, height: 1080 }, stage: { width: 1000, height: 2000 } }), { width: 1000, height: 562.5 });
  assert.deepEqual(lightboxFit({ natural: { width: 1920, height: 1080 }, stage: { width: 2000, height: 540 } }), { width: 960, height: 540 });
});

test('arrow keys step within the gallery and stop at its ends', () => {
  assert.equal(stepIndex(0, 1, 3), 1);
  assert.equal(stepIndex(2, 1, 3), null);
  assert.equal(stepIndex(0, -1, 3), null);
  assert.equal(stepIndex(2, -1, 3), 1);
});

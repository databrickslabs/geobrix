// The geometry of the Strata card zoom, kept free of the DOM so node tests cover it: the hover preview's size and place, whether it is
// worth showing, the lightbox's fit, and the arrow-key step.

/** The hover preview is this share of the content width. */
export const PREVIEW_SHARE = 0.5;
/** The gap kept between a preview and the viewport edge, in px. */
export const EDGE = 8;
/** A preview must be at least this many times as wide as its card picture, or it adds nothing over the card. */
export const MIN_GROWTH = 1.15;

/** The preview's size: half the content width at the media's aspect ratio, shrunk to fit the viewport when that is taller or wider. */
export function previewSize({ contentWidth, aspect, viewport }) {
  let width = contentWidth * PREVIEW_SHARE;
  let height = width / aspect;
  const maxH = viewport.height - 2 * EDGE;
  const maxW = viewport.width - 2 * EDGE;
  if (height > maxH) { height = maxH; width = height * aspect; }
  if (width > maxW) { width = maxW; height = width / aspect; }
  return { width, height };
}

/** The preview's top-left corner: centred on the card picture, then clamped inside the viewport. */
export function previewPlace({ anchor, size, viewport }) {
  const clamp = (v, lo, hi) => Math.max(lo, Math.min(v, hi));
  return {
    left: clamp(anchor.left + anchor.width / 2 - size.width / 2, EDGE, viewport.width - EDGE - size.width),
    top: clamp(anchor.top + anchor.height / 2 - size.height / 2, EDGE, viewport.height - EDGE - size.height),
  };
}

/** Whether a preview is clearly larger than the picture it enlarges; on a narrow page it is not, and the click alone enlarges. */
export function worthPreview({ previewWidth, anchorWidth }) {
  return previewWidth >= anchorWidth * MIN_GROWTH;
}

/** The lightbox's media box: the media's own size, scaled down (never up) until it fits the stage. */
export function lightboxFit({ natural, stage }) {
  const width = Math.min(natural.width, stage.width, (stage.height * natural.width) / natural.height);
  return { width, height: (width * natural.height) / natural.width };
}

/** The index an arrow key steps to, or null at the ends of the gallery. */
export function stepIndex(index, dir, count) {
  const next = index + dir;
  return next < 0 || next >= count ? null : next;
}

// The address of a step in the presenter's words: #<topic>/<label>, both in link form (#raster/3d-terrain). A link names what the viewer reads, so
// renaming a label changes its link; step ids never appear in a URL.
import { nearestShown, positionOf } from "./cut";
import { slug } from "./slug";
import { labelOf, type Act } from "./types";

/** What a link (or a cut from a link) says as the page opens it: the toast's words, and the button it offers. */
export interface Notice {
  text: string;
  /** "Show it": the id of a hidden step the link named; the button brings it back and goes there. */
  show?: string;
  /** "Show all": the button clears the cut. */
  showAll?: boolean;
}

export function hashFor(act: Act, stepIdx: number): string {
  return `#${act.id}/${slug(labelOf(act.steps[stepIdx] ?? act.steps[0]))}`;
}

// "#topic", "#topic/label", either with a slash at the end. The parts are read in link form, so capitals and the label as it reads both work.
const HASH = /^#\/?([^/]+)(?:\/([^/]*))?\/?$/;

/**
 * The step a hash opens in the shown talk: the step it names; for a step the cut hides, the next shown one (and a note offering to show it); for a
 * label the topic does not have, the topic's first shown step (and a note); for a topic the talk does not have, the first shown step. Undefined for no
 * hash, or one that is not a step's shape: the page opens at its start.
 */
export function resolveHash(hash: string, all: Act[], shown: Act[]): { act: string; step: number; notice?: Notice } | undefined {
  if (shown.length === 0) return undefined;
  let raw = hash.trim();
  try {
    raw = decodeURIComponent(raw);
  } catch (_e) {
    // a stray % stays as it is
  }
  const m = HASH.exec(raw);
  if (!m) return undefined;
  const topic = all.find((a) => a.id === slug(m[1]));
  if (!topic) return { act: shown[0].id, step: 0 };
  const label = m[2] ? slug(m[2]) : "";
  const step = label ? topic.steps.find((s) => slug(labelOf(s)) === label) : undefined;
  if (!step) {
    const at = nearestShown(all, shown, topic.steps[0].id, true);
    return label ? { ...at, notice: { text: `No step '${label}' in ${topic.title}` } } : at;
  }
  const here = positionOf(shown, step.id);
  if (here) return here;
  return { ...nearestShown(all, shown, step.id), notice: { text: `${labelOf(step)} is hidden in this cut.`, show: step.id } };
}

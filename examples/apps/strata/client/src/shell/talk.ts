// What the page opens with: the cut (a ?cut= link's, else the one kept from the last visit), the talk it shows, the step the hash names in it, and the
// one note to say. Pure: App applies it (saves a linked cut, takes the param out of the address, shows the note).
import { applyCut, decodeCut, hidesAll, normalizeCut, stepIds, type Cut } from "./cut";
import { resolveHash, type Notice } from "./hash";
import { readCut } from "./prefs";
import type { Act } from "./types";

export interface Boot {
  cut: Cut;
  shown: Act[];
  start?: { act: string; step: number };
  /** The cut came from a `?cut=` link: it becomes the kept cut, and `search` is the query without it. */
  fromLink: boolean;
  /** `cut` is to be written as the kept cut: a link's cut, or a kept one that was normalized (a hide-everything cut is rewritten as no cut, so its note is said once). */
  save: boolean;
  search: string;
  /** One note at a time: a link to a hidden or unknown step wins over "Cut from link". */
  notice?: Notice;
}

export function bootTalk(all: Act[], loc: { search: string; hash: string }, storage?: Parameters<typeof readCut>[1]): Boot {
  const params = new URLSearchParams(loc.search);
  const link = params.get("cut");
  let cut: Cut;
  let notice: Notice | undefined;
  let save = false;
  if (link !== null) {
    const d = decodeCut(all, link);
    params.delete("cut");
    if (!d.everything && d.cut.hidden.size === 0 && d.unknown.length > 0) {
      // Every item is one the talk does not have (a stale link after a label was renamed): the presenter's own cut is not wiped for it.
      cut = normalizeCut(all, readCut(new Set(stepIds(all)), storage));
      notice = { text: `Cut from link: nothing in this talk matched (${d.unknown.join(", ")}); your cut is unchanged.` };
    } else {
      cut = d.cut;
      save = true;
      const missing = d.unknown.length ? ` Not in this talk: ${d.unknown.join(", ")}.` : "";
      const n = cut.hidden.size;
      notice = d.everything
        ? { text: `The link hides everything, so the whole talk is shown.${missing}` }
        : { text: `Cut from link: ${n} ${n === 1 ? "step" : "steps"} hidden.${missing}`, showAll: n > 0 };
    }
  } else {
    const kept = readCut(new Set(stepIds(all)), storage);
    cut = normalizeCut(all, kept);
    save = cut.hidden.size !== kept.length;
    // A kept cut that would hide every step shows the whole talk, and says so (a link's own note covers its case).
    if (kept.length > 0 && hidesAll(all, { hidden: new Set(kept) })) notice = { text: "The kept cut hid every step, so the whole talk is shown." };
  }
  const shown = applyCut(all, cut);
  const r = resolveHash(loc.hash, all, shown);
  if (r?.notice) notice = r.notice;
  const rest = params.toString();
  return { cut, shown, start: r ? { act: r.act, step: r.step } : undefined, fromLink: link !== null, save, search: rest ? `?${rest}` : "", notice };
}

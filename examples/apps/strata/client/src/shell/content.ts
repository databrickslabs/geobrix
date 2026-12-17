import { checkTiming } from "../../../server/timing";
import { LAYER_DEFS, stepLayers } from "../map/layers";
import { cardProblems, overviewProblems } from "./hoodCard";
import { slug } from "./slug";
import { zoomIns, type ActsFile, type AgentQuestion, type DrawerSource, type Explainers } from "./types";

const KINDS = ["architecture", "map", "panel"];
const PUBLIC_SOURCE = /^https:\/\/(docs\.databricks\.com|www\.databricks\.com|databrickslabs\.github\.io)\//;
const TARGET = /^[a-z0-9][a-z0-9_-]*$/;
const ISO_DATE = /^\d{4}-\d{2}-\d{2}$/;
const LABEL_MAX = 24;

interface Opts {
  explainers: Explainers;
  fileExists: (repoRelativePath: string) => boolean;
}

function isNum(v: unknown): v is number {
  return typeof v === "number" && Number.isFinite(v);
}

export function validateActs(data: unknown, { explainers, fileExists }: Opts): string[] {
  const problems: string[] = [];
  const acts = (data as ActsFile | undefined)?.acts;
  if (!Array.isArray(acts) || acts.length === 0) return ["acts: expected a non-empty list"];
  const ids = new Set<string>();
  const dup = (kind: string, id: string): boolean => {
    const k = `${kind}:${id}`;
    if (ids.has(k)) {
      problems.push(`${kind} ${id}: duplicate id`);
      return true;
    }
    ids.add(k);
    return false;
  };
  // A label never reads as a topic in a link: #raster/<label> and ?cut=<topic> must not be mistaken for each other.
  const topicSlugs = new Set(acts.filter((a) => typeof a?.title === "string").map((a) => slug(a.title)));
  for (const act of acts) {
    if (!act.id || !act.title || !Array.isArray(act.steps) || act.steps.length === 0) {
      problems.push(`act ${act.id ?? "?"}: needs id, title and steps`);
      continue;
    }
    dup("act", act.id);
    if (slug(act.title) !== act.id) problems.push(`act ${act.id}: its id must be "${slug(act.title)}", the link form of its title (links read #<topic>/<step>)`);
    const labelSlugs = new Set<string>();
    for (const s of act.steps) {
      const where = `step ${s.id ?? "?"}`;
      if (!s.id || !s.title) problems.push(`${where}: needs id and title`);
      else dup("step", s.id);
      if (typeof s.label !== "string" || !s.label.trim()) problems.push(`${where}: needs a label, 1 to 3 words: the footer, the caption and the link name the step by it`);
      else {
        const ls = slug(s.label);
        if (s.label.length > LABEL_MAX) problems.push(`${where}: label "${s.label}" is over ${LABEL_MAX} characters: 1 to 3 words`);
        if (!ls) problems.push(`${where}: label "${s.label}" has no letter or digit to make its link`);
        else if (labelSlugs.has(ls)) problems.push(`${where}: label "${s.label}" reads as "${ls}" in a link, as another step's label in ${act.title} does`);
        else if (topicSlugs.has(ls)) problems.push(`${where}: label "${s.label}" reads as "${ls}" in a link, the name of a topic`);
        labelSlugs.add(ls);
      }
      if (!KINDS.includes(s.kind)) {
        problems.push(`${where}: kind must be one of ${KINDS.join(", ")}`);
        continue;
      }
      if (s.explainer && !(s.explainer in explainers)) problems.push(`${where}: explainer "${s.explainer}" is not in explainers.yaml`);
      if (s.kind === "architecture") {
        if (!s.diagram) problems.push(`${where}: an architecture step needs a diagram`);
        if (s.reveals !== undefined && !(Number.isInteger(s.reveals) && s.reveals >= 1)) problems.push(`${where}: reveals must be an integer of 1 or more`);
        if (s.reveal_start !== undefined && !(Number.isInteger(s.reveal_start) && s.reveal_start >= 0 && s.reveal_start < (s.reveals ?? 1))) problems.push(`${where}: reveal_start must be a whole number from 0 to reveals - 1 (the stage the step opens at)`);
      } else if (s.reveal_start !== undefined) problems.push(`${where}: only an architecture step has reveal_start`);
      if (s.kind === "panel" && !s.panel) problems.push(`${where}: a panel step needs a panel`);
      if (s.layout !== undefined && s.layout !== "wide") problems.push(`${where}: layout must be "wide"`);
      if (s.layout === "wide" && s.over_map) problems.push(`${where}: a wide panel is not over the map`);
      if (s.kind === "map" && !s.view) problems.push(`${where}: a map step needs a view`);
      if (s.view) {
        const v = s.view;
        if (!Array.isArray(v.center) || v.center.length !== 2 || !v.center.every(isNum)) problems.push(`${where}: view.center must be [lon, lat]`);
        else if (Math.abs(v.center[0]) > 180 || Math.abs(v.center[1]) > 90) problems.push(`${where}: view.center is out of range`);
        if (!isNum(v.zoom) || v.zoom < 0 || v.zoom > 22) problems.push(`${where}: view.zoom must be between 0 and 22`);
      }
      for (const [i, v] of zoomIns(s).entries()) {
        const name = Array.isArray(s.zoom_in) ? `zoom_in[${i}]` : "zoom_in";
        if (!Array.isArray(v.center) || v.center.length !== 2 || !v.center.every(isNum) || Math.abs(v.center[0]) > 180 || Math.abs(v.center[1]) > 90) problems.push(`${where}: ${name}.center must be [lon, lat]`);
        if (!isNum(v.zoom) || v.zoom < 0 || v.zoom > 22) problems.push(`${where}: ${name}.zoom must be between 0 and 22`);
      }
      for (const d of s.drawer ?? []) {
        if (d.image && (typeof d.image.src !== "string" || !/^[\w-]+\.png$/.test(d.image.src) || !d.image.alt?.trim() || !d.image.label?.trim())) problems.push(`${where}: a drawer image needs a png name, an alt and a label`);
      }
      if (s.switch) {
        const w = s.switch;
        if (typeof w.label !== "string" || !w.label.trim()) problems.push(`${where}: switch.label must say something`);
        if (!Array.isArray(w.options) || w.options.length < 2) problems.push(`${where}: switch.options needs at least two choices`);
        else {
          const ids = new Set<string>();
          for (const o of w.options) {
            if (!o || typeof o.id !== "string" || typeof o.label !== "string" || typeof o.layer !== "string") problems.push(`${where}: each switch option needs an id, a label and a layer`);
            else {
              if (ids.has(o.id)) problems.push(`${where}: switch option ${o.id} is there twice`);
              ids.add(o.id);
              if (o.layer.includes("{year}") && !(Array.isArray(w.years) && w.years.length)) problems.push(`${where}: switch option ${o.id} names a {year} and the switch has no years`);
              if (Array.isArray(w.years) && w.years.length && !o.layer.includes("{year}")) problems.push(`${where}: switch option ${o.id} does not name {year}, so the year row is hidden while it is selected`);
            }
          }
          if (!w.start || !ids.has(w.start.option)) problems.push(`${where}: switch.start.option must be one of the options`);
          if (w.years && w.start && w.start.year !== undefined && !w.years.includes(w.start.year)) problems.push(`${where}: switch.start.year must be one of the years`);
        }
      }
      if (s.callout) {
        const c = s.callout;
        if (typeof c.text !== "string" || !c.text.trim()) problems.push(`${where}: callout.text must say something`);
        if (!Array.isArray(c.box) || c.box.length !== 4 || !c.box.every(isNum) || c.box[0] >= c.box[2] || c.box[1] >= c.box[3]) problems.push(`${where}: callout.box must be [west, south, east, north]`);
      }
      if (s.aoi_switch !== undefined && typeof s.aoi_switch !== "boolean") problems.push(`${where}: aoi_switch must be true or false`);
      if (s.lease !== undefined && s.lease !== "hero" && s.lease !== "escarpment") problems.push(`${where}: lease must be hero or escarpment`);
      if (s.outline_only !== undefined && !(Array.isArray(s.outline_only) && s.outline_only.length > 0 && s.outline_only.every((l) => typeof l === "string"))) problems.push(`${where}: outline_only must be a list of layer ids`);
      if (s.quiet !== undefined && !(Array.isArray(s.quiet) && s.quiet.length > 0 && s.quiet.every((l) => typeof l === "string" && !!LAYER_DEFS[l] && LAYER_DEFS[l].kind === "raster" && (s.layers ?? []).includes(l)))) problems.push(`${where}: quiet must be a list of raster layers the step draws`);
      for (const key of ["story", "context"] as const) {
        const v = s[key];
        if (v !== undefined && !(Array.isArray(v) && v.length > 0 && v.every((l) => typeof l === "string" && !!LAYER_DEFS[l]))) problems.push(`${where}: ${key} must be a list of layer ids the map knows`);
      }
      if (s.story && s.context) for (const l of s.story) if (s.context.includes(l)) problems.push(`${where}: ${l} is in both story and context`);
      if (s.off !== undefined) {
        if (!(Array.isArray(s.off) && s.off.length > 0 && s.off.every((l) => typeof l === "string"))) problems.push(`${where}: off must be a list of layer ids`);
        else {
          // What the step draws: its layers, the lease's, those of its switch, and the pad that goes with the viewshed.
          const draws = new Set([
            ...stepLayers(s.layers ?? [], s.lease || s.aoi_switch ? "lease" : undefined, s.view),
            ...(s.switch?.options ?? []).flatMap((o) => (typeof o?.layer === "string" ? o.layer.split(",") : [])),
            ...((s.layers ?? []).includes("viewshed") ? ["viewshed_pad"] : []),
          ]);
          for (const l of s.off) {
            if (!draws.has(l)) problems.push(`${where}: off names ${l}, which the step does not draw`);
            if (s.story?.includes(l)) problems.push(`${where}: ${l} is the story of the step, so it is not switched off`);
          }
        }
      }
      if (s.skim !== undefined && typeof s.skim !== "boolean") problems.push(`${where}: skim must be true or false`);
      if (s.layers !== undefined && !(Array.isArray(s.layers) && s.layers.every((l) => typeof l === "string"))) problems.push(`${where}: layers must be a list of ids`);
      // A card on the GeoBrix side shows the GeoBrix call it stands for: the step has code behind it, in an entry of its own or in a component's tab.
      const stepHood = s.explainer ? (explainers[s.explainer] as { hood?: { side?: string } } | undefined)?.hood : undefined;
      if (stepHood?.side === "geobrix" && !(s.drawer ?? []).length) {
        problems.push(`${where}: its card is on the GeoBrix side, so it shows the GeoBrix call: add a drawer entry (file, start, lang) for the code the card stands for`);
      }
      // "This step" is the overview of the whole step: its code is never the code of a component's tab (the tabs have it), and a map or panel step's overview says why and
      // the step end to end.
      const code = (d: DrawerSource) => `${d.file}::${d.start}::${d.end ?? ""}`;
      const tabCode = new Set((s.drawer ?? []).filter((d) => d.target !== undefined).map(code));
      for (const d of (s.drawer ?? []).filter((x) => x.target === undefined)) {
        if (tabCode.has(code(d))) problems.push(`${where}: the code of "This step" (${d.file}, ${d.start}) is the code of a tab: show it in the tab, and give the step the call that ties the pieces together, or no code`);
      }
      if (s.kind !== "architecture" && s.explainer) {
        const h = (explainers[s.explainer] as { hood?: unknown } | undefined)?.hood;
        if (h) problems.push(...overviewProblems(h as never, `${where} overview`));
      }
      const carded = new Set<string>();
      for (const d of s.drawer ?? []) {
        if (!d.file || !d.start || !d.lang) problems.push(`${where}: a drawer entry needs file, start and lang`);
        else if (!fileExists(d.file)) problems.push(`${where}: drawer file ${d.file} does not exist`);
        if (d.inclusive !== undefined && (typeof d.inclusive !== "boolean" || !d.end)) problems.push(`${where}: inclusive is true or false, and goes with an end`);
        const dd = d as DrawerSource & { label?: unknown };
        if (dd.label !== undefined) problems.push(`${where}: a drawer entry's label is now its headline`);
        const hasCard = ["headline", "sentence", "side", "facts", "docs", "icon", "tab"].some((k) => (d as unknown as Record<string, unknown>)[k] !== undefined);
        if (d.target === undefined) {
          if (hasCard) problems.push(`${where}: an entry with no target is the step's own view, which has its card in explainers.yaml; give the entry a target to give it a card`);
          continue;
        }
        if (typeof d.target !== "string" || !TARGET.test(d.target)) {
          problems.push(`${where}: a drawer target is lower-case letters, digits, - and _ (got ${JSON.stringify(d.target)})`);
          continue;
        }
        if (!carded.has(d.target)) {
          carded.add(d.target);
          problems.push(...cardProblems(d as never, `${where}, target ${d.target}`, { tab: true }));
        } else if (hasCard) {
          problems.push(`${where}: only the first entry of the target "${d.target}" carries its card`);
        }
      }
    }
  }
  // Every step has its seconds, and an act that still writes its minutes writes the ones its steps add up to.
  problems.push(...checkTiming(acts.filter((a) => Array.isArray(a.steps))));
  return problems;
}

/** What is wrong with the questions an agent step offers as chips. */
export function questionProblems(questions: unknown, key: string): string[] {
  const out: string[] = [];
  if (!Array.isArray(questions) || questions.length === 0) return [`${key}: questions is a non-empty list`];
  const seen = new Set<string>();
  for (const q of questions as Partial<AgentQuestion>[]) {
    const where = `${key} question ${q?.id ?? "?"}`;
    for (const f of ["id", "label", "text", "shows", "typical"] as const) if (typeof q?.[f] !== "string" || !q[f]!.trim()) out.push(`${where}: needs a ${f}`);
    if (typeof q?.label === "string" && q.label.length > 32) out.push(`${where}: the label is over 32 characters`);
    if (typeof q?.id === "string") {
      if (seen.has(q.id)) out.push(`${where}: duplicate id`);
      if (q.follows !== undefined && !seen.has(q.follows)) out.push(`${where}: follows ${q.follows}, which is not an earlier question`);
      seen.add(q.id);
    }
    if (q?.tier !== undefined && q.tier !== "scale") out.push(`${where}: tier is scale, or left out`);
    if (q?.needs !== undefined && q.needs !== "gauges") out.push(`${where}: needs is gauges, or left out`);
    if (q?.slow !== undefined && typeof q.slow !== "boolean") out.push(`${where}: slow is true or false`);
    if (q?.layers !== undefined) {
      if (!Array.isArray(q.layers) || q.layers.length === 0) out.push(`${where}: layers is a non-empty list of layer keys, or left out`);
      else for (const l of q.layers) if (!Object.prototype.hasOwnProperty.call(LAYER_DEFS, l)) out.push(`${where}: layers names ${JSON.stringify(l)}, which is not a layer of the map`);
    }
    if (q?.requires !== undefined) {
      if (!Array.isArray(q.requires) || q.requires.length === 0) out.push(`${where}: requires is a non-empty list of layer keys, or left out`);
      else for (const l of q.requires) if (!(q.layers ?? []).includes(l)) out.push(`${where}: requires names ${JSON.stringify(l)}, which is not one of its layers`);
    }
  }
  const texts = (questions as { text?: string }[]).map((q) => q.text);
  if (new Set(texts).size !== texts.length) out.push(`${key}: two questions have the same text`);
  return out;
}

export function validateExplainers(data: unknown): string[] {
  const problems: string[] = [];
  const ex = data as Explainers | undefined;
  if (!ex || typeof ex !== "object") return ["explainers: expected a map"];
  for (const [key, e] of Object.entries(ex)) {
    if (!e.headline || !e.lead) problems.push(`${key}: needs a headline and a lead`);
    if (!e.hood) problems.push(`${key}: needs a hood, the step's card in the under-the-hood drawer`);
    else problems.push(...cardProblems(e.hood as never, `${key} hood`));
    for (const [engine, line] of Object.entries(e.why ?? {})) if (typeof line !== "string" || !line.trim()) problems.push(`${key} why ${engine}: needs a sentence`);
    if (e.start !== undefined) {
      const ids = Array.isArray(e.start) ? e.start : [e.start];
      if (ids.length === 0) problems.push(`${key}: start names no question`);
      ids.forEach((id, i) => {
        const q = (e.questions ?? []).find((x) => x.id === id);
        const last = i === ids.length - 1;
        if (!q) problems.push(`${key}: start names ${JSON.stringify(id)}, which is not one of its questions`);
        // Only the last one has to be there wherever the app runs: it is the fallback. An earlier one may be a question of the scale tier or one that reads the gauges.
        else if (q.follows !== undefined || (last && (q.needs !== undefined || q.tier !== undefined))) problems.push(`${key}: start is ${id}, which needs ${q.needs ?? q.tier ?? "an earlier question"}: ${last ? "the panel starts with a question of the static tables" : "a start is not a follow-up"}`);
      });
    }
    if (e.followup !== undefined) {
      for (const f of ["label", "prompt", "note"] as const) if (typeof e.followup[f] !== "string" || !e.followup[f].trim()) problems.push(`${key}: the follow-up ${f} is empty`);
      if (typeof e.followup.prompt === "string" && e.followup.prompt.trim() && !e.followup.prompt.includes("{lease}")) problems.push(`${key}: the follow-up prompt needs {lease}, where the lease's name goes`);
    }
    if (e.questions !== undefined) problems.push(...questionProblems(e.questions, key));
    if (e.general !== undefined) {
      const byId = new Map((e.questions ?? []).map((q) => [q.id, q]));
      if (!Array.isArray(e.general) || e.general.length === 0) problems.push(`${key}: general is a non-empty list of question ids, or left out`);
      else
        for (const id of e.general) {
          const q = byId.get(id);
          if (!q) problems.push(`${key}: general names ${JSON.stringify(id)}, which is not one of its questions`);
          else if (q.follows !== undefined || q.needs !== undefined) problems.push(`${key}: general names ${id}, which needs ${q.needs ?? "an earlier question"}: the list fills with questions that can be asked at once`);
        }
    }
    (e.claims ?? []).forEach((c, i) => {
      const where = `${key} claim ${i + 1}`;
      if (!c.text) problems.push(`${where}: needs text`);
      if (!PUBLIC_SOURCE.test(c.source ?? "")) problems.push(`${where}: source must be a public docs.databricks.com, www.databricks.com or databrickslabs.github.io URL`);
      if (!("reviewed" in c)) problems.push(`${where}: needs a reviewed field`);
      else if (typeof c.reviewed !== "string" || !ISO_DATE.test(c.reviewed)) problems.push(`${where}: reviewed must be a YYYY-MM-DD date`);
    });
  }
  return problems;
}

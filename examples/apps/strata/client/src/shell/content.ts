import { checkTiming } from "../../../server/timing";
import type { ActsFile, Explainers } from "./types";

const KINDS = ["architecture", "map", "panel"];
const PUBLIC_SOURCE = /^https:\/\/(docs\.databricks\.com|www\.databricks\.com|databrickslabs\.github\.io)\//;
const TARGET = /^[a-z0-9][a-z0-9_-]*$/;
const ISO_DATE = /^\d{4}-\d{2}-\d{2}$/;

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
  for (const act of acts) {
    if (!act.id || !act.title || !Array.isArray(act.steps) || act.steps.length === 0) {
      problems.push(`act ${act.id ?? "?"}: needs id, title and steps`);
      continue;
    }
    dup("act", act.id);
    for (const s of act.steps) {
      const where = `step ${s.id ?? "?"}`;
      if (!s.id || !s.title) problems.push(`${where}: needs id and title`);
      else dup("step", s.id);
      if (!KINDS.includes(s.kind)) {
        problems.push(`${where}: kind must be one of ${KINDS.join(", ")}`);
        continue;
      }
      if (s.explainer && !(s.explainer in explainers)) problems.push(`${where}: explainer "${s.explainer}" is not in explainers.yaml`);
      if (s.kind === "architecture") {
        if (!s.diagram) problems.push(`${where}: an architecture step needs a diagram`);
        if (s.reveals !== undefined && !(Number.isInteger(s.reveals) && s.reveals >= 1)) problems.push(`${where}: reveals must be an integer of 1 or more`);
      }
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
      if (s.aoi_switch !== undefined && typeof s.aoi_switch !== "boolean") problems.push(`${where}: aoi_switch must be true or false`);
      if (s.skim !== undefined && typeof s.skim !== "boolean") problems.push(`${where}: skim must be true or false`);
      if (s.layers !== undefined && !(Array.isArray(s.layers) && s.layers.every((l) => typeof l === "string"))) problems.push(`${where}: layers must be a list of ids`);
      const labels = new Map<string, string>();
      for (const d of s.drawer ?? []) {
        if (!d.file || !d.start || !d.lang) problems.push(`${where}: a drawer entry needs file, start and lang`);
        else if (!fileExists(d.file)) problems.push(`${where}: drawer file ${d.file} does not exist`);
        if (d.target === undefined) {
          if (d.label !== undefined) problems.push(`${where}: a drawer entry with a label needs a target`);
          continue;
        }
        if (typeof d.target !== "string" || !TARGET.test(d.target)) {
          problems.push(`${where}: a drawer target is lower-case letters, digits, - and _ (got ${JSON.stringify(d.target)})`);
          continue;
        }
        if (typeof d.label !== "string" || !d.label.trim()) {
          problems.push(`${where}: the drawer target "${d.target}" needs a label, the name of the component`);
          continue;
        }
        const had = labels.get(d.target);
        if (had !== undefined && had !== d.label) problems.push(`${where}: the drawer target "${d.target}" has two labels ("${had}" and "${d.label}")`);
        labels.set(d.target, d.label);
      }
    }
  }
  // Every step has its seconds, and an act that still writes its minutes writes the ones its steps add up to.
  problems.push(...checkTiming(acts.filter((a) => Array.isArray(a.steps))));
  return problems;
}

export function validateExplainers(data: unknown): string[] {
  const problems: string[] = [];
  const ex = data as Explainers | undefined;
  if (!ex || typeof ex !== "object") return ["explainers: expected a map"];
  for (const [key, e] of Object.entries(ex)) {
    if (!e.headline || !e.lead) problems.push(`${key}: needs a headline and a lead`);
    for (const [engine, line] of Object.entries(e.why ?? {})) if (typeof line !== "string" || !line.trim()) problems.push(`${key} why ${engine}: needs a sentence`);
    if (e.prompt !== undefined && (typeof e.prompt !== "string" || !e.prompt.trim())) problems.push(`${key}: the prompt is empty`);
    if (e.followup !== undefined) {
      for (const f of ["label", "prompt", "note"] as const) if (typeof e.followup[f] !== "string" || !e.followup[f].trim()) problems.push(`${key}: the follow-up ${f} is empty`);
      if (typeof e.followup.prompt === "string" && e.followup.prompt.trim() && !e.followup.prompt.includes("{lease}")) problems.push(`${key}: the follow-up prompt needs {lease}, where the lease's name goes`);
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

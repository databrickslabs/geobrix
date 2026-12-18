// The names the app shows for the ids of its data: a question Genie suggests says `Lease A (hero)` or `the AOI-S area`, which the audience should read as the app
// names them. The table is content/aliases.json; the pre-show vetting keeps a copy (lakeflow `verify/genie_recommends.py`, ALIASES) that a test holds equal, and
// rewrites a suggestion before it asks it, so what the chip shows is what was asked. Fresh ideas are rewritten the same way before they are shown.
import table from "../../../content/aliases.json";

export interface AliasTable {
  /** The id of a lease in the data -> the name the app shows (the prefix of its label on the switch, aoi.ts). */
  leases: Record<string, string>;
  /** The screening area, as the app says it in a sentence. */
  area: string;
  /** Each rule: a case-insensitive regular expression with no capture groups, and what its match becomes. */
  rules: { find: string; to: string }[];
}

export const NAMES: AliasTable = table;

const RULES = NAMES.rules.map((r) => ({ re: new RegExp(r.find, "gi"), to: r.to }));

/** A question in the app's names. A match at the start is capitalised; nothing else is touched, and a clean question comes back as it was. */
export function cleanQuestion(text: string): string {
  let out = text;
  for (const { re, to } of RULES) out = out.replace(re, (_m, offset: number) => (offset === 0 ? to.charAt(0).toUpperCase() + to.slice(1) : to));
  return out;
}

/** The sentence that tells Genie the app's names, where the map is about the leases or the screening area (so a map of wells is not asked about leases); else "". */
export function namesAsk(titles: readonly string[], area: string): string {
  if (!/lease|screening|loving and ward/i.test(`${area} ${titles.join(" ")}`)) return "";
  const leases = Object.values(NAMES.leases);
  return ` Use these names where they apply: ${leases.slice(0, -1).join(", ")}, ${leases[leases.length - 1]} and ${NAMES.area}.`;
}

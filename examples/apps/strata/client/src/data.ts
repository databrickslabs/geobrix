import { parse } from "yaml";
import { derivedMinutes } from "../../server/timing";
import actsRaw from "../../content/acts.yaml?raw";
import explainersRaw from "../../content/explainers.yaml?raw";
import functionsJson from "./generated/functions.json";
import sourcesJson from "./generated/sources.json";
import type { Act, Explainers } from "./shell/types";
import type { FnChip, SourceEntry } from "./shell/sources";

/** The acts of the script, with each act's minutes derived from its steps. */
export const acts: Act[] = (parse(actsRaw).acts as Act[]).map((a) => ({ ...a, minutes: derivedMinutes(a) }));
export const explainers: Explainers = parse(explainersRaw);
export const sources = sourcesJson as Record<string, SourceEntry>;
export const functionChips = functionsJson as Record<string, FnChip>;

import { parse } from "yaml";
import actsRaw from "../../content/acts.yaml?raw";
import explainersRaw from "../../content/explainers.yaml?raw";
import sourcesJson from "./generated/sources.json";
import type { Act, Explainers } from "./shell/types";
import type { SourceEntry } from "./shell/sources";

export const acts: Act[] = parse(actsRaw).acts;
export const explainers: Explainers = parse(explainersRaw);
export const sources = sourcesJson as Record<string, SourceEntry>;

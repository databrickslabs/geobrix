import { parse } from "yaml";
import { derivedMinutes } from "../../server/timing";
import actsRaw from "../../content/acts.yaml?raw";
import answersRaw from "../../content/answers.yaml?raw";
import explainersRaw from "../../content/explainers.yaml?raw";
import sourcesRaw from "../../content/sources.yaml?raw";
import functionsJson from "./generated/functions.json";
import sourcesJson from "./generated/sources.json";
import type { FigureTable } from "./agent/shown";
import type { Act, Explainers } from "./shell/types";
import type { FnChip, SourceEntry } from "./shell/sources";
import type { SourceCards } from "./shell/sourceCards";

/** The acts of the script, with each act's minutes derived from its steps. */
export const acts: Act[] = (parse(actsRaw).acts as Act[]).map((a) => ({ ...a, minutes: derivedMinutes(a) }));
export const explainers: Explainers = parse(explainersRaw);
/** The figures a step's card shows, and the words a question asks for each (content/answers.yaml). */
export const figureTable = parse(answersRaw) as FigureTable;
/** Where each dataset of the talk comes from: the cards of the Sources step. (`sources` below is the code the under-the-hood drawer shows.) */
export const datasetCards = parse(sourcesRaw) as SourceCards;
export const sources = sourcesJson as Record<string, SourceEntry>;
export const functionChips = functionsJson as Record<string, FnChip>;

import type { ComponentType } from "react";
import { AgentWiring } from "./diagrams/AgentWiring";
import { AppServing } from "./diagrams/AppServing";
import { Architecture } from "./diagrams/Architecture";
import { Agent } from "./panels/Agent";
import { AoiStats } from "./panels/AoiStats";
import { AoiOverlay } from "./panels/AoiSwitch";
import { Engines } from "./panels/Engines";
import { Payload } from "./panels/Payload";
import { ReplayCard } from "./panels/Replay";
import { WhatsNew } from "./diagrams/WhatsNew";
import { WhatsNext } from "./private/WhatsNext";
import { ChangeCard } from "./panels/ChangeCard";
import { ScaleChangeCard } from "./panels/ScaleChangeCard";
import { ViewshedCard } from "./panels/ViewshedCard";
import { ScreeningCard } from "./panels/ScreeningCard";
import { ComplexCard } from "./panels/ComplexCard";
import { Scenario } from "./panels/Scenario";
import { ScalePanel } from "./scale/ScaleViews";
import { Registry as RegistryTable } from "./panels/Registry";
import { Sources } from "./panels/Sources";
import { Lod } from "./diagrams/Lod";
import { OpenTypes } from "./diagrams/OpenTypes";
import { PipelineGraph } from "./diagrams/PipelineGraph";
import { ProductAndGeoBrix } from "./diagrams/ProductAndGeoBrix";
import { RastersAsFiles } from "./diagrams/RastersAsFiles";
import { RasterPipeline } from "./diagrams/RasterPipeline";
import { Registry } from "./diagrams/Registry";
import { ServingSchema, ServingSchemaShort } from "./diagrams/ServingSchema";
import { ThreeEngines } from "./diagrams/ThreeEngines";
import type { DiagramProps } from "./diagrams/util";
import { WhatWouldItTake } from "./diagrams/WhatWouldItTake";
import { Zerobus } from "./diagrams/Zerobus";

export type { DiagramProps };

export interface PanelProps {
  overMap: boolean;
}

/** The diagram a step names in acts.yaml. Each takes the reveal stage and draws up to it. */
export const diagrams: Record<string, ComponentType<DiagramProps>> = {
  "formats-to-registry": Registry,
  "lod-pyramid": Lod,
  "rasters-as-file": RastersAsFiles,
  "raster-pipeline": RasterPipeline,
  "zerobus-to-delta": Zerobus,
  "one-copy-three-engines": ThreeEngines,
  "pipeline-graph": PipelineGraph,
  "serving-schema": ServingSchema,
  "serving-schema-short": ServingSchemaShort,
  "how-the-app-serves": AppServing,
  "architecture-overview": Architecture,
  "whats-new": WhatsNew,
  "whats-next": WhatsNext,
  "where-geobrix-helps": ProductAndGeoBrix,
  "what-would-it-take": WhatWouldItTake,
  "open-spatial-types": OpenTypes,
  "agent-wiring": AgentWiring,
};
export const panels: Record<string, ComponentType<PanelProps>> = {
  "sources-panel": Sources,
  "registry-table": RegistryTable,
  "aoi-raster-stats": AoiStats,
  "variant-inspector": Payload,
  "engine-compare": Engines,
  "agent-panel": Agent,
  "scale-panel": ScalePanel,
  scenario: Scenario,
};

/** A card drawn over the map on a map step, by step id. */
export const overlays: Record<string, ComponentType> = {
  "reg-complex": ComplexCard,
  "reg-zoom": ComplexCard,
  "ras-change": ChangeCard,
  "ras-scale-change": ScaleChangeCard,
  "ras-viewshed": ViewshedCard,
  "tel-replay": ReplayCard,
  "eng-tiles": AoiOverlay,
  "eng-screening": () => <ScreeningCard />,
};

export function Coming({ what, name }: { what: "diagram" | "panel" | "map"; name: string }) {
  if (!import.meta.env.DEV) return null;
  return (
    <div className="coming" role="note">
      <span className="badge status-coming-soon">coming</span>
      <span className="coming-what">{what}</span>
      <code>{name}</code>
    </div>
  );
}

import type { ComponentType } from "react";

export interface DiagramProps {
  reveal: number;
  reveals: number;
}

export interface PanelProps {
  overMap: boolean;
}

export const diagrams: Record<string, ComponentType<DiagramProps>> = {};
export const panels: Record<string, ComponentType<PanelProps>> = {};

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

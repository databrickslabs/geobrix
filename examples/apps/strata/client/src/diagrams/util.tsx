export interface DiagramProps {
  /** The reveal stage shown, 0 to reveals - 1. */
  reveal: number;
  reveals: number;
}

/** Class for an element that appears at a reveal stage; a hidden one is display:none, so its animation starts when it shows. */
export function at(reveal: number, stage: number, cls = ""): string | undefined {
  if (reveal >= stage) return cls || undefined;
  return cls ? `${cls} gone` : "gone";
}

export interface LegendItem {
  cls: string;
  text: string;
}

export function Legend({ items, end }: { items: LegendItem[]; end?: string }) {
  return (
    <div className="legend">
      {items.map((i) => (
        <span key={i.text}>
          <i className={`sw ${i.cls}`} />
          {i.text}
        </span>
      ))}
      {end && <span className="legend-end">{end}</span>}
    </div>
  );
}

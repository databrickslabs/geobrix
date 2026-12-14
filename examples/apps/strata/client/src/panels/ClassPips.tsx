import { SCREENING_CLASSES, type ClassCounts } from "../map/screeningClasses";

/** Eight small marks, one for each class of asset in the order of the legend, filled for the classes a cell holds; its label names which. */
export function ClassPips({ row }: { row: ClassCounts }) {
  const marks = SCREENING_CLASSES.map((c) => ({ label: c.label, on: c.has(row) }));
  if (marks.every((m) => m.on === null)) return null;
  const has = marks.filter((m) => m.on).map((m) => m.label);
  const lacks = marks.filter((m) => m.on === false).map((m) => m.label);
  return (
    <span className="class-pips" role="img" aria-label={`Has: ${has.length ? has.join(", ") : "none"}`} title={`Classes present\nHas: ${has.join(", ") || "none"}\nLacks: ${lacks.join(", ") || "none"}`}>
      {marks.map((m) => (
        <i key={m.label} data-on={m.on === null ? "unknown" : m.on ? "1" : "0"} />
      ))}
    </span>
  );
}

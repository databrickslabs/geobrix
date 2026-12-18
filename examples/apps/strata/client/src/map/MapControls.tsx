import type { LayerSwitch } from "../shell/types";

/** The layers an option shows at a flight: one, or several named with commas ("isobands,contours"). */
export const layersOf = (sw: LayerSwitch, option: string, year: number | undefined): string[] => splitLayers((sw.options.find((o) => o.id === option)?.layer ?? "").replace("{year}", String(year ?? "")));

/** The layer an option shows at a flight, as the script names it (a comma list when it shows several). */
export const layerOf = (sw: LayerSwitch, option: string, year: number | undefined): string => layersOf(sw, option, year).join(",");

/** The layers a switch's `layer` field names: a comma list. */
export const splitLayers = (layer: string): string[] => layer.split(",").map((l) => l.trim()).filter(Boolean);

/** Every layer the switch can show: the step asks for all of them, and the switch hides all but one. */
export function switchLayers(sw: LayerSwitch): string[] {
  const out = new Set<string>();
  for (const o of sw.options) for (const y of sw.years?.length ? sw.years : [undefined]) for (const l of splitLayers(o.layer.replace("{year}", String(y ?? "")))) out.add(l);
  return [...out];
}

export interface SwitchChoice {
  option: string;
  year?: number;
}

/** The buttons of a layer switch: the choices, and the flights when it has them. A choice whose tiles are not made yet is there and says it is building. */
export function BandSwitch({ sw, choice, present, onChoice }: { sw: LayerSwitch; choice: SwitchChoice; present: (layer: string) => boolean; onChoice: (c: SwitchChoice) => void }) {
  return (
    <div className="map-switch" role="group" aria-label={sw.label} data-switch={choice.option} data-year={choice.year ?? ""}>
      <span className="ms-label">{sw.label}</span>
      <span className="ms-row">
        {sw.options.map((o) => {
          const here = layersOf(sw, o.id, choice.year).every(present);
          return (
            <button key={o.id} type="button" className="ms-btn" aria-pressed={choice.option === o.id} data-option={o.id} data-building={here ? undefined : "1"} onClick={() => onChoice({ ...choice, option: o.id })}>
              {o.label}
              {!here && <small> · building</small>}
            </button>
          );
        })}
      </span>
      {sw.years && sw.years.length > 1 && (
        <span className="ms-row" aria-label="Flight">
          {sw.years.map((y) => (
            <button key={y} type="button" className="ms-btn" aria-pressed={choice.year === y} data-year={y} onClick={() => onChoice({ ...choice, year: y })}>
              {y}
            </button>
          ))}
        </span>
      )}
    </div>
  );
}

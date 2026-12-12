import type { View } from "./types";

interface Props {
  view: View;
  layers: string[];
  visible: boolean;
  dimmed: boolean;
}

// A stand-in for the live map: it stays mounted under every step so the camera keeps its last view.
export function MapLayer({ view, layers, visible, dimmed }: Props) {
  return (
    <div
      className={`map-layer${visible ? " is-visible" : ""}${dimmed ? " is-dimmed" : ""}`}
      aria-hidden={!visible}
      data-zoom={view.zoom}
      data-center={view.center.join(",")}
      data-layers={layers.join(",")}
    />
  );
}

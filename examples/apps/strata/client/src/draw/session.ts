// The one drawing in progress, shared by the map (which feeds it mouse events) and the panels (which show it).
import { drawnAoi } from "../aoi";
import { IDLE, step, type DrawEvent, type DrawnOutline, type DrawState } from "./machine";

export class DrawSession {
  private state: DrawState = IDLE;
  private listeners = new Set<() => void>();

  constructor(private readonly onDone: (outline: DrawnOutline) => void) {}

  subscribe = (fn: () => void): (() => void) => {
    this.listeners.add(fn);
    return () => this.listeners.delete(fn);
  };

  get = (): DrawState => this.state;

  isDrawing = (): boolean => this.state.status === "drawing";

  dispatch(event: DrawEvent): void {
    const out = step(this.state, event);
    if (out.state === this.state && !out.done) return;
    this.state = out.state;
    if (out.done) this.onDone(out.done);
    this.listeners.forEach((l) => l());
  }

  reset(): void {
    this.state = IDLE;
    this.listeners.forEach((l) => l());
  }
}

export const drawSession = new DrawSession((o) => drawnAoi.set(o));

/** Escape, Backspace and Enter while drawing. They are not presenter keys, so nothing else listens for them. */
export function drawKeyEvent(key: string, typing: boolean): DrawEvent | null {
  if (typing) return null;
  if (key === "Escape") return { type: "cancel" };
  if (key === "Backspace") return { type: "undo" };
  if (key === "Enter") return { type: "finish" };
  return null;
}

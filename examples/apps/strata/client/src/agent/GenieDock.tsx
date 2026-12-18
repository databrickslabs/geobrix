// The Genie Agent, docked in the map as in most map apps: a pill at the bottom of every step with the map in view, open by itself on the Agent topic's Genie
// step. `/` or a click opens it; – and × minimize it, and nothing is lost. It is placed in the room the caption, the legend and the map's switch leave
// (dockSlot.ts), read from their boxes after every render and on a resize.
import type { KeyboardEvent, PointerEvent as ReactPointerEvent } from "react";
import { useEffect, useLayoutEffect, useRef, useState, useSyncExternalStore } from "react";
import type { Bounds } from "../map/answerPlaces";
import type { askGenie } from "../queries/genie";
import type { OnMap } from "./answerOnMap";
import { clampRect, dockPlace, fromPlace, nudge, toPlace } from "./dockPlace";
import { dockSlot, dockWidth, openWant, PILL, PILL_STATE, type Box, type Slot } from "./dockSlot";
import { GenieConversation, useWaited } from "./GenieConversation";
import { drawsOn, genieDock, isOpen, type DockState } from "./genieDockStore";
import { prefetchRecommends } from "./recommends";
import { RESET_TIP } from "../map/mapReset";
import { fmtElapsed } from "../panels/format";

/** What the Clear button says it does, in the style of the Reset map tip: it empties the conversation in view, and the earlier questions stay. */
export const CLEAR_TIP = "Clear\nEmpties the question and the answer, and resets the Agent map to how it opens. The earlier questions stay";

/** What the pill says of the question while one is out or answered elsewhere: null where it asks as usual. `away`: the step in view does not draw the answer, so a click goes back to the Agent step. */
export interface PillState {
  kind: "asking" | "ready" | "failed";
  text: string;
  tip: string;
  away: boolean;
}
export function pillState(s: Pick<DockState, "phase" | "shownOn">, stepId: string, waited: number): PillState | null {
  const away = !drawsOn(s, stepId);
  const go = away ? "Back to the Agent step, where the question and the answer are" : "Opens the dock, where the question and the answer are";
  if (s.phase === "asking") return { kind: "asking", text: `Genie is answering · ${fmtElapsed(waited)}`, tip: `Genie is answering\n${go}`, away };
  if (!away) return null;
  if (s.phase === "done") return { kind: "ready", text: "Answer ready · back to Agent", tip: `Answer ready\n${go}`, away };
  if (s.phase === "error") return { kind: "failed", text: "Genie could not answer · back to Agent", tip: `Genie could not answer\n${go}`, away };
  return null;
}

/** What the dock keeps clear of: the caption and cards of a map step, the column of a panel over the map, the legend's parts, and the map's switch. */
export const OBSTACLES = ".stage-map > :not(h1), .stage-panel.over-map .panel-head, .stage-panel.over-map .panel-body, .map-legend > *, .map-controls > *";

export interface GenieDockProps {
  stepId: string;
  /** The runner's request for the step in view: a presenter's open or minimize lasts until the next one. */
  request: number;
  /** The step's title, under the dock's name. */
  title: string;
  /** The map is in view (a map step, or a panel over the map). */
  visible: boolean;
  onMap?: OnMap | null;
  outside?: number;
  onFly?: () => void;
  viewBounds?: () => Bounds | null;
  /** The layers on the map, for the Suggestions: the step's, less those switched off in the legend, plus those added. */
  layers?: readonly string[];
  /** The layers the step opens with (its own, less its `off`): where `layers` differ, the dock says the map has changed. */
  defaultLayers?: readonly string[];
  /** The figures the step's card shows. */
  answers?: readonly string[];
  ask?: typeof askGenie;
  /** Goes to the Agent step: what the pill does on a map that does not draw the answer. */
  onGoAgent?: () => void;
}

function boxesIn(host: HTMLElement, own: HTMLElement): Box[] {
  const h = host.getBoundingClientRect();
  return [...host.querySelectorAll(OBSTACLES)]
    .filter((o) => !own.contains(o))
    .map((o) => {
      const r = o.getBoundingClientRect();
      return { left: r.left - h.left, top: r.top - h.top, right: r.right - h.left, bottom: r.bottom - h.top };
    })
    .filter((b) => b.right > b.left && b.bottom > b.top);
}

export function GenieDock({ stepId, request, title, visible, onMap = null, outside = 0, onFly, viewBounds, layers, defaultLayers, answers, ask, onGoAgent }: GenieDockProps) {
  const s = useSyncExternalStore(genieDock.subscribe, genieDock.get);
  const open = isOpen(s, stepId, request);
  // The seconds a question has waited, counted here too: the pill on another step counts them while the conversation is not drawn.
  const waited = useWaited(s.phase === "asking" ? s.askedAt : null);
  const state = pillState(s, stepId, waited);
  // A conversation to clear: a question out, an answer, or words in the box.
  const clearable = s.phase !== "idle" || s.draft !== null;
  // An answer is on the map now (a focus or a layer of its own): the header and the pill say so, and a click on either resets the map.
  const answerOn = !!onMap && onMap.kind !== "table";
  // The pill is wider where it holds words of its own or buttons beside them.
  const roomy = !!state || clearable || answerOn;
  // Where the presenter has moved the open dock (a fraction of the stage), if they have: the pill is always in its default slot.
  const place = useSyncExternalStore(dockPlace.subscribe, dockPlace.get);
  const root = useRef<HTMLElement>(null);
  const pill = useRef<HTMLButtonElement>(null);
  const [slot, setSlot] = useState<Slot | null>(null);
  // What Genie recommends for the step is read as it comes into view, so the list is there when the presenter opens it.
  useEffect(() => {
    if (visible) void prefetchRecommends(stepId);
  }, [visible, stepId]);
  const measure = () => {
    const el = root.current;
    const host = el?.closest<HTMLElement>(".stage-host");
    if (!el || !host) return;
    const h = host.getBoundingClientRect();
    const stage = { width: h.width, height: h.height };
    let next: Slot;
    if (open && place) {
      // Moved by the presenter: placed by its top, clamped to the stage at the size it has now (so a resize, or a taller answer, brings it back inside).
      const want = openWant(stage);
      const width = Math.min(dockWidth(stage.width), stage.width);
      const height = Math.min(el.getBoundingClientRect().height || want.height, want.height);
      const at = clampRect({ ...fromPlace(place, stage), width, height }, stage);
      next = { left: at.left, top: at.top, width, bottom: 0, height: want.height };
    } else next = dockSlot(stage, open ? openWant(stage) : roomy ? PILL_STATE : PILL, boxesIn(host, el));
    setSlot((prev) => (prev && prev.left === next.left && prev.width === next.width && prev.bottom === next.bottom && prev.height === next.height && prev.top === next.top ? prev : next));
  };
  const measureRef = useRef(measure);
  measureRef.current = measure;
  // The observer watches the stage and every obstacle in it; a box that mounts later (a legend once the layers load, a map's switch) is watched from the render that shows it.
  const watcher = useRef<ResizeObserver | null>(null);
  const watch = () => {
    const host = root.current?.closest(".stage-host");
    if (host) for (const o of host.querySelectorAll(OBSTACLES)) watcher.current?.observe(o);
  };
  // After every render: the caption, the legend and the switch change with the step, the layers and the camera. Set only when the slot moves.
  useLayoutEffect(() => {
    watch();
    measureRef.current();
  });
  useEffect(() => {
    const host = root.current?.closest(".stage-host");
    if (!host || typeof ResizeObserver === "undefined") return;
    const ro = new ResizeObserver(() => measureRef.current());
    watcher.current = ro;
    ro.observe(host);
    watch();
    // A box that the map mounts on its own (its switch, the legend once the layers load) does not render the dock and does not resize the stage: a change in the
    // stage's tree measures again, once a frame, and the new box is watched from then on. The dock's own changes (an answer, a keystroke) are not the room's.
    let frame = 0;
    const mo =
      typeof MutationObserver === "undefined"
        ? null
        : new MutationObserver((records) => {
            if (frame || records.every((r) => root.current?.contains(r.target))) return;
            frame = requestAnimationFrame(() => {
              frame = 0;
              watch();
              measureRef.current();
            });
          });
    mo?.observe(host, { childList: true, subtree: true });
    return () => {
      ro.disconnect();
      mo?.disconnect();
      if (frame) cancelAnimationFrame(frame);
      watcher.current = null;
    };
  }, [visible, open, stepId, request]);
  // The open dock tells the stage how high it can reach, so the map's own controls drawn over it (the swipe's grip and years) sit above it, not under it.
  useLayoutEffect(() => {
    const host = root.current?.closest<HTMLElement>(".stage-host");
    if (!host || !open || !slot) return;
    // The swipe's grip sits above the dock where the dock is in the lower part of the stage; a dock moved to the top leaves it where it is.
    const stageHeight = host.getBoundingClientRect().height;
    const top = slot.top ?? stageHeight - slot.bottom - slot.height;
    if (top + slot.height / 2 > stageHeight / 2) host.style.setProperty("--dock-top", `${top}px`);
    return () => {
      host.style.removeProperty("--dock-top");
    };
  }, [open, slot, visible]);
  // A minimize puts the focus back on the pill, so the keyboard is not left on nothing.
  const [refocus, setRefocus] = useState(false);
  useEffect(() => {
    if (open || !refocus) return;
    pill.current?.focus();
    setRefocus(false);
  }, [open, refocus]);
  const minimize = () => {
    setRefocus(true);
    genieDock.setOpen(request, false);
  };
  // Escape is the way out of the box: while the textarea has the focus the clicker's keys are the typist's, so the keyboard has no other.
  const onKey = (e: KeyboardEvent<HTMLElement>) => {
    if (e.key === "Escape" && !e.defaultPrevented) minimize();
  };
  // The header moves the dock: a drag with the pointer (held to the stage, kept from the map under it), the arrow keys (16 px, Shift 64) and Home from the focused handle,
  // and a double-click puts it back. The place is the dock's top-left as a fraction of the stage.
  const drag = useRef<{ x: number; y: number; left: number; top: number; width: number; height: number } | null>(null);
  const stageOf = () => {
    const host = root.current?.closest<HTMLElement>(".stage-host");
    const h = host?.getBoundingClientRect();
    const own = root.current?.getBoundingClientRect();
    return h && own ? { stage: { width: h.width, height: h.height }, rect: { left: own.left - h.left, top: own.top - h.top, width: own.width, height: own.height } } : null;
  };
  const inButton = (t: EventTarget) => (t as Element).closest?.("button") !== null;
  const onGripDown = (e: ReactPointerEvent<HTMLElement>) => {
    if (e.button !== 0 || inButton(e.target)) return;
    const at = stageOf();
    if (!at) return;
    e.stopPropagation();
    drag.current = { x: e.clientX, y: e.clientY, ...at.rect };
    e.currentTarget.setPointerCapture?.(e.pointerId);
  };
  const onGripMove = (e: ReactPointerEvent<HTMLElement>) => {
    const d = drag.current;
    const at = stageOf();
    if (!d || !at) return;
    e.stopPropagation();
    dockPlace.set(toPlace(clampRect({ ...d, left: d.left + e.clientX - d.x, top: d.top + e.clientY - d.y }, at.stage), at.stage));
  };
  const onGripUp = (e: ReactPointerEvent<HTMLElement>) => {
    if (!drag.current) return;
    drag.current = null;
    e.currentTarget.releasePointerCapture?.(e.pointerId);
  };
  const onGripKey = (e: KeyboardEvent<HTMLElement>) => {
    const at = stageOf();
    if (!at) return;
    const to = nudge(at.rect, e.key, e.shiftKey, at.stage);
    if (to === undefined) return;
    // These keys are the dock's while its handle has the focus: the talk's arrows do not step.
    e.preventDefault();
    e.stopPropagation();
    if (to === null) dockPlace.reset();
    else dockPlace.set(toPlace(to, at.stage));
  };
  // An action, not a status: it takes the answer off the map. The pill has little room, so its label is the shorter.
  const resetChip = (cls: string, label: string) => (
    <button type="button" className={`chip genie-answer-chip ${cls}`} data-answer-chip="1" aria-label={`${label}: clear the answer from the map and go back to this step's view`} data-tip={RESET_TIP} onClick={() => genieDock.resetMap()}>
      <span aria-hidden="true">↺</span> {label}
    </button>
  );
  const clearButton = (cls: string) => (
    <button type="button" className={`chip genie-clear ${cls}`} data-clear="1" aria-label="Clear: empty the question and the answer, and reset the map" data-tip={CLEAR_TIP} onClick={() => genieDock.clear()}>
      Clear
    </button>
  );
  if (!visible) return null;
  // `bottom` is the lift above an obstacle the band could not clear; the open dock is held to the height that leaves it under the stage's top margin.
  const style = slot
    ? slot.top !== undefined
      ? { left: slot.left, top: slot.top, width: slot.width, bottom: "auto", maxHeight: slot.height, transform: "none" }
      : { left: slot.left, width: slot.width, bottom: slot.bottom, ...(open ? { maxHeight: slot.height } : {}), transform: "none" }
    : undefined;
  return (
    <section ref={root} className="genie-dock" role="region" aria-label="Genie Agent" data-state={open ? "open" : "min"} style={style} onKeyDown={open ? onKey : undefined}>
      {open ? (
        <>
          <header className="genie-head" data-draggable="1" onPointerDown={onGripDown} onPointerMove={onGripMove} onPointerUp={onGripUp} onPointerCancel={onGripUp} onMouseDown={(e) => !inButton(e.target) && e.stopPropagation()} onDoubleClick={(e) => !inButton(e.target) && dockPlace.reset()}>
            <div className="genie-grip" role="button" tabIndex={0} aria-label="Move the Genie dock" aria-keyshortcuts="ArrowUp ArrowDown ArrowLeft ArrowRight Home" data-tip={"Move the dock\nDrag the header, or use the arrow keys (Shift for bigger steps); double-click or Home puts it back"} onKeyDown={onGripKey}>
              <span className="genie-icon" aria-hidden="true" />
            </div>
            <div className="genie-names">
              <p className="genie-name">Genie Agent</p>
              <p className="genie-sub">{title}</p>
            </div>
            {answerOn && resetChip("genie-head-chip", "Reset map")}
            {clearable && clearButton("genie-head-clear")}
            <button type="button" className="btn-icon genie-min" aria-label="Minimize the Genie Agent" data-tip={"Minimize\nThe question and the answer stay"} onClick={minimize}>
              &ndash;
            </button>
            <button type="button" className="btn-icon genie-close" aria-label="Close the Genie Agent" data-tip={"Close\nThe question and the answer stay"} onClick={minimize}>
              &times;
            </button>
          </header>
          <div className="genie-body">
            <GenieConversation stepId={stepId} onMap={onMap} outside={outside} onFly={onFly} viewBounds={viewBounds} layers={layers} defaultLayers={defaultLayers} answers={answers} ask={ask} />
          </div>
        </>
      ) : (
        <button
          ref={pill}
          type="button"
          className="genie-pill"
          data-pill={state?.kind}
          aria-keyshortcuts={state ? undefined : "/"}
          data-tip={state ? state.tip : "Ask the Genie Agent\nPress / to type a question"}
          onClick={() => (state?.away && onGoAgent ? onGoAgent() : genieDock.focusAsk(request))}
        >
          <span className="genie-icon" aria-hidden="true" />
          <span className="genie-pill-text">
            {state ? (
              state.text
            ) : (
              <>
                Ask <strong>Genie Agent</strong> about this map…
              </>
            )}
          </span>
          {!state && (
            <kbd className="genie-key" aria-hidden="true">
              /
            </kbd>
          )}
        </button>
      )}
      {!open && (clearable || (answerOn && !state)) && (
        <span className="genie-pill-actions">
          {answerOn && !state && resetChip("genie-pill-chip", "Reset map")}
          {clearable && clearButton("genie-pill-clear")}
        </span>
      )}
      {!open && (
        <button type="button" className="genie-pill-ideas" aria-label="Suggestions for this map" data-tip={"Suggestions\nQuestions this map is about"} onClick={() => genieDock.openIdeas(request, "suggest")}>
          <span aria-hidden="true">✦</span>
        </button>
      )}
    </section>
  );
}

import { describe, expect, test } from "vitest";
import { HINT, IDLE, showKm2, step, type Corner, type DrawEvent, type DrawState } from "../draw/machine";
import { DrawSession } from "../draw/session";

// A lease-sized square, about 4 km on a side.
const A: Corner = [-103.7, 31.9];
const B: Corner = [-103.66, 31.9];
const C: Corner = [-103.66, 31.94];
const D: Corner = [-103.7, 31.94];

function run(events: DrawEvent[], from: DrawState = IDLE) {
  let state = from;
  let done;
  for (const e of events) {
    const out = step(state, e);
    state = out.state;
    done = out.done ?? done;
  }
  return { state, done };
}
const click = (point: Corner, nearFirst = false): DrawEvent => ({ type: "click", point, nearFirst });

describe("the draw state machine", () => {
  test("nothing happens until the tool is started", () => {
    expect(run([click(A), { type: "move", point: B }, { type: "finish" }]).state).toBe(IDLE);
  });

  test("start, click the corners, double-click: the outline is kept as a polygon in WKT", () => {
    const { state, done } = run([{ type: "start" }, click(A), click(B), click(C), click(D), { type: "finish" }]);
    expect(state.status).toBe("idle");
    expect(done?.corners).toEqual([A, B, C, D]);
    expect(done?.wkt).toBe("POLYGON((-103.7 31.9, -103.66 31.9, -103.66 31.94, -103.7 31.94, -103.7 31.9))");
    expect(done?.areaKm2).toBeGreaterThan(15);
    expect(done?.areaKm2).toBeLessThan(20);
  });

  test("the second click of a double-click lands on the same corner and adds nothing", () => {
    const { state } = run([{ type: "start" }, click(A), click(B), click(C), click(C)]);
    expect(state.corners).toEqual([A, B, C]);
  });

  test("a click on the first corner closes the outline, once there are three", () => {
    const { state, done } = run([{ type: "start" }, click(A), click(B), click(C), click(A, true)]);
    expect(done?.corners).toEqual([A, B, C]);
    expect(state.status).toBe("idle");
  });

  test("a click near the first corner with fewer than three corners is just a corner", () => {
    const { state, done } = run([{ type: "start" }, click(A), click(B), click([-103.69999, 31.9], true)]);
    expect(done).toBeUndefined();
    expect(state.corners).toHaveLength(3);
  });

  test("finishing with fewer than three corners says what to do and keeps drawing", () => {
    const { state, done } = run([{ type: "start" }, click(A), click(B), { type: "finish" }]);
    expect(done).toBeUndefined();
    expect(state.status).toBe("drawing");
    expect(state.message).toMatch(/at least three corners/);
  });

  test("Escape cancels and keeps nothing", () => {
    const { state, done } = run([{ type: "start" }, click(A), click(B), click(C), { type: "cancel" }]);
    expect(done).toBeUndefined();
    expect(state).toEqual(IDLE);
  });

  test("undo takes back the last corner", () => {
    const { state } = run([{ type: "start" }, click(A), click(B), click(C), { type: "undo" }]);
    expect(state.corners).toEqual([A, B]);
    expect(run([{ type: "start" }, { type: "undo" }]).state.corners).toEqual([]);
  });

  test("the pointer is followed while drawing", () => {
    expect(run([{ type: "start" }, { type: "move", point: B }]).state.hover).toEqual(B);
  });

  test("an outline that crosses itself is refused with a plain message, and the tool is off", () => {
    // A bow tie: A B D C crosses between B-D and C-A.
    const { state, done } = run([{ type: "start" }, click(A), click(B), click(D), click(C), { type: "finish" }]);
    expect(done).toBeUndefined();
    expect(state.status).toBe("idle");
    expect(state.message).toBe("The outline crosses itself. Draw it again without crossing.");
  });

  test("an outline over the cap is refused and says its size and the limit", () => {
    const big: Corner[] = [[-104, 31], [-103, 31], [-103, 32], [-104, 32]];
    const { state, done } = run([{ type: "start" }, ...big.map((p) => click(p)), { type: "finish" }]);
    expect(done).toBeUndefined();
    expect(state.status).toBe("idle");
    expect(state.message).toMatch(/^That area is 10,\d{3} km², over the 100 km² limit for a lease\. Draw a smaller one\.$/);
  });

  test("starting again clears the message and the corners", () => {
    const failed = run([{ type: "start" }, click(A), { type: "finish" }, { type: "cancel" }]).state;
    expect(run([{ type: "start" }], failed).state).toEqual({ status: "drawing", corners: [], hover: null, message: HINT });
  });

  test("areas are shown to one decimal, and whole from 100", () => {
    expect(showKm2(12.44)).toBe("12.4 km²");
    expect(showKm2(0.8)).toBe("0.8 km²");
    expect(showKm2(99.96)).toBe("100.0 km²");
    expect(showKm2(123.4)).toBe("123 km²");
  });
});

describe("the draw session", () => {
  test("keeps the outline when it is done, tells listeners, and ignores events while idle", () => {
    const kept: unknown[] = [];
    const s = new DrawSession((o) => kept.push(o));
    let heard = 0;
    s.subscribe(() => heard++);
    s.dispatch({ type: "finish" });
    expect(heard).toBe(0);
    s.dispatch({ type: "start" });
    expect(s.isDrawing()).toBe(true);
    for (const p of [A, B, C]) s.dispatch(click(p));
    s.dispatch({ type: "finish" });
    expect(s.isDrawing()).toBe(false);
    expect(kept).toHaveLength(1);
    expect(heard).toBe(5);
  });
});

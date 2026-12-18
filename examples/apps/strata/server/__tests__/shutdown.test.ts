import { EventEmitter } from "node:events";
import { describe, expect, test } from "vitest";
import { stopBeforeExit, type ProcessLike } from "../shutdown";

function fakeProc() {
  const emitter = new EventEmitter();
  const exits: (number | undefined)[] = [];
  const proc = {
    prependOnceListener: (s: string, fn: () => void) => emitter.prependOnceListener(s, fn),
    exit: ((code?: number) => void exits.push(code)) as ProcessLike["exit"],
  };
  return { proc, emitter, exits };
}
const tick = (ms = 5) => new Promise((r) => setTimeout(r, ms));

describe("stopBeforeExit", () => {
  test("an exit after SIGTERM waits until the stop has finished", async () => {
    const { proc, emitter, exits } = fakeProc();
    let finish!: () => void;
    stopBeforeExit(proc, () => new Promise<void>((r) => (finish = r)), 1000);
    emitter.emit("SIGTERM");
    // AppKit's handler calls exit right after.
    proc.exit(0);
    await tick();
    expect(exits).toEqual([]);
    finish();
    await tick();
    expect(exits).toEqual([0]);
  });

  test("a stop that hangs does not hold the exit for more than the timeout", async () => {
    const { proc, emitter, exits } = fakeProc();
    stopBeforeExit(proc, () => new Promise<void>(() => undefined), 30);
    emitter.emit("SIGINT");
    proc.exit(1);
    await tick(10);
    expect(exits).toEqual([]);
    await tick(60);
    expect(exits).toEqual([1]);
  });

  test("a stop that fails does not block the exit", async () => {
    const { proc, emitter, exits } = fakeProc();
    stopBeforeExit(proc, () => Promise.reject(new Error("close failed")), 1000);
    emitter.emit("SIGTERM");
    proc.exit(0);
    await tick();
    expect(exits).toEqual([0]);
  });

  test("without a signal an exit is untouched, and the handler runs before any other", async () => {
    const { proc, emitter, exits } = fakeProc();
    const order: string[] = [];
    emitter.on("SIGTERM", () => order.push("appkit"));
    stopBeforeExit(proc, async () => void order.push("stop"), 1000);
    proc.exit(3);
    expect(exits).toEqual([3]);
    emitter.emit("SIGTERM");
    expect(order).toEqual(["stop", "appkit"]);
  });
});

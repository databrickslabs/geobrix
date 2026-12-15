import { expect, test } from "vitest";
import { acts } from "../data";
import { actNumberOf, announcement, formatClock, timerFromSearch } from "../shell/format";

test("the timer starts hidden and is shown only by ?timer=1", () => {
  expect(timerFromSearch("")).toBe(false);
  expect(timerFromSearch("?timer=0")).toBe(false);
  expect(timerFromSearch("?timer=yes")).toBe(false);
  expect(timerFromSearch("?x=1")).toBe(false);
  expect(timerFromSearch("?timer=1")).toBe(true);
  expect(timerFromSearch("?a=b&timer=1")).toBe(true);
});

test("formatClock pads minutes and seconds", () => {
  expect(formatClock(0)).toBe("00:00");
  expect(formatClock(75)).toBe("01:15");
  expect(formatClock(3600)).toBe("60:00");
  expect(formatClock(-5)).toBe("00:00");
});

test("the announcement names the act, the step and its title", () => {
  expect(announcement(1, 2, "Click the complex polygon")).toBe("Act 1, step 3: Click the complex polygon");
});

test("the acts are numbered as the tabs read: the first tab is Act 1, the last is Act 6, and no act is Act 0", () => {
  expect(acts.map((a) => actNumberOf(acts, a.id))).toEqual([1, 2, 3, 4, 5, 6]);
  expect(acts.map((a) => a.title)).toEqual(["Architecture", "Registration", "Raster", "Telemetry", "Three engines", "Agent"]);
  expect(actNumberOf(acts, "no-such-act")).toBe(0);
});

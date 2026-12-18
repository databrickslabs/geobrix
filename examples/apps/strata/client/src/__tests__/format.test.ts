import { expect, test } from "vitest";
import { acts } from "../data";
import { announcement, formatClock, timerFromSearch } from "../shell/format";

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

test("the announcement names the topic, the step's label and its heading", () => {
  expect(announcement("Raster", "3D terrain", "The Pecos breaks in 3D")).toBe("Raster · 3D terrain: The Pecos breaks in 3D");
});

test("the topics read as names, in the running order", () => {
  expect(acts.map((a) => a.title)).toEqual(["Architecture", "Registration", "Raster", "Telemetry", "Engines", "Agent"]);
});

import { describe, expect, test } from "vitest";
import { fmtElapsed, fmtMs, fmtTiles } from "../panels/format";

// The engine badge's numbers are the point of it: they are written to fit (three digits and a unit), never cut.
describe("a time as the screen says it", () => {
  test.each([
    [null, "–"],
    [0.4, "0.4 ms"],
    [4.2, "4.2 ms"],
    [9.99, "10 ms"],
    [10, "10 ms"],
    [694, "694 ms"],
    [999, "999 ms"],
    [999.6, "1.00 s"],
    [1000, "1.00 s"],
    [1030, "1.03 s"],
    [9994, "9.99 s"],
    [12_400, "12.4 s"],
    [59_949, "59.9 s"],
    [59_999, "1.0 min"],
    [60_000, "1.0 min"],
    [72_000, "1.2 min"],
    [599_000, "10 min"],
    [3_600_000, "1.0 h"],
  ])("%s ms reads %s", (ms, text) => {
    expect(fmtMs(ms)).toBe(text);
  });

  test("the number is never more than 4 characters, whatever the size", () => {
    for (const ms of [0.01, 3, 9.99, 10, 99.5, 999.5, 1000, 9999, 59_999, 60_000, 599_999, 3_599_999, 3_600_000, 86_400_000]) {
      const [num] = fmtMs(ms).split(" ");
      expect(num.length, `${ms} ms -> ${fmtMs(ms)}`).toBeLessThanOrEqual(4);
    }
  });
});

describe("a count of tiles as the screen says it", () => {
  test.each([
    [0, "0"],
    [66, "66"],
    [1234, "1,234"],
    [9999, "9,999"],
    [10_000, "10.0K"],
    [12_345, "12.3K"],
    [99_949, "99.9K"],
    [99_950, "100K"],
    [123_456, "123K"],
    [999_499, "999K"],
    [999_999, "1.0M"],
    [1_000_000, "1.0M"],
    [1_234_567, "1.2M"],
    [12_300_000, "12.3M"],
    [316_340_000, "316M"],
    [1_000_000_000, "1.0B"],
  ])("%s reads %s", (n, text) => {
    expect(fmtTiles(n)).toBe(text);
  });

  test("it is never more than 6 characters", () => {
    for (const n of [9999, 10_000, 99_999, 100_000, 999_999, 1e6, 9.99e6, 99.9e6, 999e6, 1e9, 12.3e9]) expect(fmtTiles(n).length, String(n)).toBeLessThanOrEqual(6);
  });
});

// A clock that counts is read as a clock: whole seconds, then minutes and seconds, never a measurement's decimals.
describe("a wait as a clock", () => {
  test.each([
    [0, "0 s"],
    [999, "0 s"],
    [1_000, "1 s"],
    [3_400, "3 s"],
    [42_900, "42 s"],
    [59_000, "59 s"],
    [60_000, "1 min"],
    [65_000, "1 min 5 s"],
    [125_000, "2 min 5 s"],
    [599_000, "9 min 59 s"],
    [600_000, "10 min"],
    [719_000, "11 min"],
    [750_000, "12 min"],
    [3_599_000, "59 min"],
    [3_600_000, "1 h"],
    [3_900_000, "1 h 5 min"],
    [-5_000, "0 s"],
    [null, "–"],
    [Number.NaN, "–"],
  ])("%s ms reads %s", (ms, text) => {
    expect(fmtElapsed(ms)).toBe(text);
  });
});

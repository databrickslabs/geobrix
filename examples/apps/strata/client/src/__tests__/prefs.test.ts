import { expect, test } from "vitest";
import { BASEMAP_KEY, readBasemap, readSkim, readStepByStep, saveBasemap, saveSkim, saveStepByStep, SKIM_KEY, STEP_BY_STEP_KEY } from "../shell/prefs";

function memory(init: Record<string, string> = {}) {
  const m = new Map(Object.entries(init));
  return { getItem: (k: string) => m.get(k) ?? null, setItem: (k: string, v: string) => void m.set(k, v), m };
}
const blocked = {
  getItem: () => {
    throw new Error("blocked");
  },
  setItem: () => {
    throw new Error("blocked");
  },
};

test("with nothing saved the basemap is gray and skim is off", () => {
  const s = memory();
  expect(readBasemap(s)).toBe("gray");
  expect(readSkim(s)).toBe(false);
});

test("a saved basemap choice and skim come back", () => {
  const s = memory();
  saveBasemap("topo", s);
  saveSkim(true, s);
  expect(s.m.get(BASEMAP_KEY)).toBe("topo");
  expect(s.m.get(SKIM_KEY)).toBe("1");
  expect(readBasemap(s)).toBe("topo");
  expect(readSkim(s)).toBe(true);
  saveBasemap("imagery", s);
  saveSkim(false, s);
  expect(readBasemap(s)).toBe("imagery");
  expect(readSkim(s)).toBe(false);
  saveBasemap("gray", s);
  expect(readBasemap(s)).toBe("gray");
});

test("a value nobody wrote is ignored", () => {
  const s = memory({ [BASEMAP_KEY]: "satellite", [SKIM_KEY]: "yes" });
  expect(readBasemap(s)).toBe("gray");
  expect(readSkim(s)).toBe(false);
});

test("blocked storage keeps the defaults and does not throw", () => {
  expect(readBasemap(blocked)).toBe("gray");
  expect(readSkim(blocked)).toBe(false);
  expect(() => saveBasemap("topo", blocked)).not.toThrow();
  expect(() => saveSkim(true, blocked)).not.toThrow();
});

test("diagrams open fully built unless step by step was saved on, and the choice comes back", () => {
  const s = memory();
  expect(readStepByStep(s)).toBe(false);
  saveStepByStep(true, s);
  expect(STEP_BY_STEP_KEY).toBe("strata-step-by-step");
  expect(s.m.get(STEP_BY_STEP_KEY)).toBe("1");
  expect(readStepByStep(s)).toBe(true);
  saveStepByStep(false, s);
  expect(readStepByStep(s)).toBe(false);
  expect(readStepByStep(memory({ [STEP_BY_STEP_KEY]: "yes" }))).toBe(false);
  expect(readStepByStep(blocked)).toBe(false);
  expect(() => saveStepByStep(true, blocked)).not.toThrow();
});

// @vitest-environment jsdom
import { act } from "react";
import { createRoot } from "react-dom/client";
import { expect, test } from "vitest";
import { ArchitectureStep } from "../shell/Stage";
import type { Act, Step } from "../shell/types";

(globalThis as unknown as { IS_REACT_ACT_ENVIRONMENT: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

const step: Step = { id: "s", kind: "architecture", title: "Built in parts", label: "Built", reveals: 4 } as Step;
const a: Act = { id: "a", title: "A", minutes: 1, steps: [step] };

function render(stepByStep: boolean | undefined, reveal: number) {
  const el = document.createElement("div");
  act(() => createRoot(el).render(<ArchitectureStep act={a} step={step} reveal={reveal} {...(stepByStep === undefined ? {} : { stepByStep })} />));
  return el;
}

test("step by step, an architecture step says which stage is on show", () => {
  expect(render(true, 1).querySelector(".dg-progress")?.textContent).toBe("reveal 2 of 4");
});

test("built, it says nothing of stages", () => {
  expect(render(false, 3).querySelector(".dg-progress")).toBeNull();
});

test("the heading's kicker names the topic and the step's label", () => {
  expect(render(false, 3).querySelector(".dg-kicker")?.textContent).toBe("A · Built");
});

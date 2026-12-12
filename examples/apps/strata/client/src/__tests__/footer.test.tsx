// @vitest-environment jsdom
import { act } from "react";
import { createRoot } from "react-dom/client";
import { expect, test } from "vitest";
import { Footer } from "../shell/Footer";
import type { Act } from "../shell/types";

(globalThis as unknown as { IS_REACT_ACT_ENVIRONMENT: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

const a: Act = { id: "a", title: "A", minutes: 1, steps: [{ id: "s", kind: "map", title: "s" }] };

function render(props: { tileFallback?: string | null; tileP50?: number | null; tileSource?: "volume" | "rt" }) {
  const el = document.createElement("div");
  const root = createRoot(el);
  const picked: string[] = [];
  act(() =>
    root.render(
      <Footer acts={[a]} act={a} step={0} live onLive={() => undefined} tileSource={props.tileSource ?? "volume"} onTileSource={(s) => picked.push(s)} showTimer={false} onGoto={() => undefined} {...props} />,
    ),
  );
  return { el, picked };
}

test("the footer shows the fallback badge when the route served the Volume instead", () => {
  const { el } = render({ tileSource: "rt", tileFallback: "timeout", tileP50: 1511 });
  expect(el.querySelector(".badge-fallback")?.textContent).toBe("served from Volume · timeout");
  expect(el.querySelector(".tile-lat")?.textContent).toBe("p50 1511 ms");
});

test("with no fallback and no tiles read yet it shows neither", () => {
  const { el } = render({});
  expect(el.querySelector(".badge-fallback")).toBeNull();
  expect(el.querySelector(".tile-lat")).toBeNull();
});

test("the select offers the three sources", () => {
  const { el } = render({});
  expect([...el.querySelectorAll("option")].map((o) => o.value)).toEqual(["volume", "dbsql", "rt"]);
});

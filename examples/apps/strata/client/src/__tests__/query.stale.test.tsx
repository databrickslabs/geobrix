// @vitest-environment jsdom
import { act, useState } from "react";
import { createRoot, type Root } from "react-dom/client";
import { afterEach, beforeEach, expect, test } from "vitest";
import type { QueryClient, QueryResult } from "../queries/client";
import { useQuery } from "../queries/useQuery";

(globalThis as unknown as { IS_REACT_ACT_ENVIRONMENT: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

let root: Root;
let container: HTMLElement;
beforeEach(() => {
  container = document.createElement("div");
  document.body.appendChild(container);
  root = createRoot(container);
});
afterEach(() => {
  act(() => root.unmount());
  container.remove();
});

function deferredClient() {
  const calls: { key: string; resolve: (r: QueryResult) => void }[] = [];
  const client: QueryClient = {
    run: (key) =>
      new Promise<QueryResult>((resolve) => {
        calls.push({ key, resolve });
      }),
  };
  return { client, calls };
}

const rows = (name: string): QueryResult => ({ rows: [{ name }], source: "live" });

test("a query result for a request the presenter has left is dropped", async () => {
  const { client, calls } = deferredClient();
  let setRequest: (n: number) => void = () => undefined;
  function Panel() {
    const [requestId, set] = useState(1);
    setRequest = set;
    const q = useQuery(client, "registry", undefined, { requestId });
    return <p data-state={q.status}>{q.rows.map((r) => String(r.name)).join(",")}</p>;
  }
  await act(async () => root.render(<Panel />));
  await act(async () => setRequest(2));
  expect(calls).toHaveLength(2);

  // The newer query finishes first, then the stale one.
  await act(async () => calls[1].resolve(rows("new")));
  await act(async () => calls[0].resolve(rows("old")));
  expect(container.querySelector("p")?.textContent).toBe("new");
  expect(container.querySelector("p")?.getAttribute("data-state")).toBe("ready");
});

test("a stale result that finishes before the newer one does not show either", async () => {
  const { client, calls } = deferredClient();
  let setRequest: (n: number) => void = () => undefined;
  function Panel() {
    const [requestId, set] = useState(1);
    setRequest = set;
    const q = useQuery(client, "registry", undefined, { requestId });
    return <p data-state={q.status}>{q.rows.map((r) => String(r.name)).join(",")}</p>;
  }
  await act(async () => root.render(<Panel />));
  await act(async () => setRequest(2));
  await act(async () => calls[0].resolve(rows("old")));
  expect(container.querySelector("p")?.getAttribute("data-state")).toBe("loading");
  await act(async () => calls[1].resolve(rows("new")));
  expect(container.querySelector("p")?.textContent).toBe("new");
});

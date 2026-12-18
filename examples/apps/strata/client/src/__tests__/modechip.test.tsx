// @vitest-environment jsdom
import { act } from "react";
import { createRoot, type Root } from "react-dom/client";
import { afterEach, beforeEach, expect, test } from "vitest";
import { makeApi } from "../api";
import { ModeChip, modeLabel, type ModeInfo } from "../shell/ModeChip";

(globalThis as unknown as { IS_REACT_ACT_ENVIRONMENT: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

let host: HTMLElement;
let root: Root;
beforeEach(() => {
  host = document.createElement("div");
  document.body.appendChild(host);
});
afterEach(() => {
  act(() => root.unmount());
  host.remove();
});

async function mount(info: ModeInfo | null) {
  root = createRoot(host);
  await act(async () => root.render(<ModeChip read={async () => info} />));
}
const chip = () => document.querySelector<HTMLElement>(".mode-chip");

test("the fixture server's chip", async () => {
  await mount({ mode: "local-fixtures", readOnly: false });
  expect(chip()?.textContent).toBe("Local · fixtures");
  expect(chip()?.dataset.mode).toBe("local-fixtures");
});

test("a read-only local live run says it is live on the dev workspace", async () => {
  await mount({ mode: "local-live", readOnly: true });
  expect(chip()?.textContent).toBe("Local · live (dev workspace)");
});

test("a local live run that may write says so", async () => {
  await mount({ mode: "local-live", readOnly: false });
  expect(chip()?.textContent).toBe("Local · live (dev workspace) · writes on");
});

test("a deployed app, and a server that does not answer, show nothing extra", async () => {
  await mount({ mode: "deployed", readOnly: false });
  expect(chip()).toBeNull();
  expect(modeLabel(null)).toBeNull();
});

test("a write the server refused as read-only is a toast with the server's sentence", async () => {
  await mount({ mode: "local-live", readOnly: true });
  const blocked = { error: "Saving an AOI to Lakebase is off: local live is read-only.", readOnly: true };
  const api = makeApi((async () => new Response(JSON.stringify(blocked), { status: 403 })) as unknown as typeof fetch);
  await act(async () => {
    await expect(api.lakebase.save("a", "", "POLYGON((0 0,1 0,1 1,0 0))")).rejects.toThrow(/read-only/);
  });
  const toast = document.querySelector(".cache-toast");
  expect(toast?.textContent).toContain("Saving an AOI to Lakebase is off");
  expect(toast?.getAttribute("data-kind")).toBe("failed");
});

test("any other 403 is not a read-only toast", async () => {
  await mount({ mode: "local-live", readOnly: true });
  const api = makeApi((async () => new Response(JSON.stringify({ error: "no access" }), { status: 403 })) as unknown as typeof fetch);
  await act(async () => {
    await expect(api.lakebase.save("a", "", "x")).rejects.toThrow(/no access/);
  });
  expect(document.querySelector(".cache-toast")).toBeNull();
});

import { describe, expect, test } from "vitest";
import { analyticsClient } from "../queries/client";

describe("a query whose table is not made in this workspace yet", () => {
  test("the server's 200 with a reason is no rows and no failure, so nothing falls back to a recording", async () => {
    const answer = new Response(JSON.stringify({ unavailable: "the table emit_plumes is not made in this workspace yet", rows: [] }), { status: 200, headers: { "x-strata-unavailable": "the table emit_plumes is not made in this workspace yet" } });
    const out = await analyticsClient(async () => answer).run("emit_plume_ring");
    expect(out).toEqual({ rows: [], source: "live", unavailable: "the table emit_plumes is not made in this workspace yet" });
  });
  test("a real failure is still an error", async () => {
    await expect(analyticsClient(async () => new Response("no", { status: 500 })).run("emit_plume_ring")).rejects.toThrow(/500/);
  });
});

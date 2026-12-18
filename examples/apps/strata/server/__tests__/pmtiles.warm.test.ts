import path from "node:path";
import { fileURLToPath } from "node:url";
import { afterEach, describe, expect, test } from "vitest";
import { FileSource, PmtilesVolume } from "../tiles/pmtilesVolume";

const FIXTURES = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "../../fixtures");
const tick = (ms: number) => new Promise((r) => setTimeout(r, ms));
const stops: (() => void)[] = [];
afterEach(() => stops.splice(0).forEach((s) => s()));

/** A volume of the fixture archives that counts the reads that reach the files. */
function counted(ttlMs: number) {
  const reads: string[] = [];
  const volume = new PmtilesVolume((t) => {
    const inner = new FileSource(path.join(FIXTURES, `${t}.pmtiles`));
    return {
      getKey: () => inner.getKey(),
      version: () => inner.version(),
      getBytes: async (offset: number, length: number) => (reads.push(`${t}:${offset}:${length}`), inner.getBytes(offset, length)),
    };
  }, ttlMs);
  return { volume, reads };
}

describe("the headers of the catalog are kept read", () => {
  test("every archive's header is read once at the start, and an archive that is not there is skipped", async () => {
    const { volume, reads } = counted(600_000);
    stops.push(volume.warm(["vector_basin", "naip", "no_such_tileset"]));
    await tick(150);
    expect(reads.filter((r) => r.startsWith("vector_basin:0:16384"))).toHaveLength(1);
    expect(reads.filter((r) => r.startsWith("naip:0:16384"))).toHaveLength(1);
    // the first browser to ask for the header finds it
    const before = reads.length;
    const got = await volume.source("vector_basin")!.getBytes(0, 16384);
    expect(got.data.byteLength).toBeGreaterThan(100);
    expect(reads).toHaveLength(before);
  });

  test("they are read again before they expire, so the first request after a quiet time is still a hit", async () => {
    const { volume, reads } = counted(120);
    stops.push(volume.warm(["vector_basin"], 60));
    await tick(400);
    // refreshed more than once while nobody asked: the header range was read at the start and again before each expiry
    expect(reads.filter((r) => r === "vector_basin:0:16384").length).toBeGreaterThanOrEqual(3);
    stops.pop()!();
    await tick(10);
    const settled = reads.length;
    await tick(150);
    // stopped: no more reads of its own
    expect(reads).toHaveLength(settled);
  });
});

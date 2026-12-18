// The media of the Strata docs pages (docs/static/img/strata, docs/static/media/strata) are captured by scripts/capture_docs_media.mjs.
// These tests hold them to what the facts file names, to their budgets, and to carrying nothing but pixels.
import { existsSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, statSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { tableFromArrays, tableToIPC } from "apache-arrow";
import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { describe, expect, test } from "vitest";
import { BUDGET, CLIPS, ENGINE_STEP, FACTS_FILE, forbiddenIn, IMG_DIR, MEDIA_DIR, operatorNames, PILL_SHOT, REPO_ROOT, selectCapture } from "../../../scripts/docs_media.mjs";
import { acts } from "../data";
import { diagrams } from "../registry";

const facts = JSON.parse(readFileSync(FACTS_FILE, "utf8")) as {
  hero: { image: string };
  topics: { steps: { image: string }[] }[];
  clips: { src: string; poster: string }[];
  diagrams: { light: string; dark: string }[];
};
const staticDir = path.join(REPO_ROOT, "docs/static");
const filesUnder = (dir: string): string[] =>
  existsSync(dir) ? readdirSync(dir, { withFileTypes: true }).flatMap((e) => (e.isDirectory() ? filesUnder(path.join(dir, e.name)) : [path.join(dir, e.name)])) : [];
const media = [...filesUnder(IMG_DIR), ...filesUnder(MEDIA_DIR)];
const named = new Set(
  [facts.hero.image, ...facts.topics.flatMap((t) => t.steps.map((s) => s.image)), ...facts.clips.map((c) => c.src), ...facts.clips.map((c) => c.poster), ...facts.diagrams.flatMap((d) => [d.light, d.dark])].map((u) => path.join(staticDir, u)),
);
// The one picture the app page names by hand (the Genie Agent minimized), not through the facts file.
named.add(path.join(IMG_DIR, PILL_SHOT.file));
const rel = (f: string) => path.relative(staticDir, f);

/** The chunk ids of a WebP: RIFF, size, WEBP, then fourcc + little-endian size + data, padded to an even length. */
function webpChunks(buf: Buffer): string[] {
  const out: string[] = [];
  for (let o = 12; o + 8 <= buf.length; ) {
    const size = buf.readUInt32LE(o + 4);
    out.push(buf.toString("latin1", o, o + 4));
    o += 8 + size + (size % 2);
  }
  return out;
}

/** EBML: an element id (marker bits kept) and a size (marker bits dropped). */
function vint(buf: Buffer, o: number, keep: boolean): { value: number; len: number } {
  let len = 1;
  while (len <= 8 && !(buf[o] & (0x80 >> (len - 1)))) len++;
  let value = keep ? buf[o] : buf[o] & (0xff >> len);
  for (let k = 1; k < len; k++) value = value * 256 + buf[o + k];
  return { value, len };
}
function children(buf: Buffer, start: number, end: number): { id: number; data: number; end: number }[] {
  const out: { id: number; data: number; end: number }[] = [];
  for (let o = start; o < end; ) {
    const id = vint(buf, o, true);
    const size = vint(buf, o + id.len, false);
    const data = o + id.len + size.len;
    const e = size.value === 2 ** (7 * size.len) - 1 ? end : Math.min(end, data + size.value);
    out.push({ id: id.value, data, end: e });
    o = e;
  }
  return out;
}
/** The elements of the Info of a WebM's Segment, with their bytes. */
function infoOf(buf: Buffer): { id: number; text: string }[] {
  const seg = children(buf, 0, buf.length).find((c) => c.id === 0x18538067);
  if (!seg) throw new Error("no Segment");
  const info = children(buf, seg.data, seg.end).find((c) => c.id === 0x1549a966);
  return info ? children(buf, info.data, info.end).map((c) => ({ id: c.id, text: buf.toString("latin1", c.data, c.end) })) : [];
}
/** Long literal markers only: a random byte run of compressed data matches a short pattern by chance. */
const BINARY = [/cloud\.databricks\.com/i, /azuredatabricks\.net/i, /gcp\.databricks\.com/i, /@databricks\.com/i, /\/Users\//, /localhost:\d/i, /creation_time/, /Lav[fc]\d/];

/** A protobuf varint, a length-delimited field and a message, enough to write a vector tile with one string attribute. */
const varint = (n: number): number[] => (n < 128 ? [n] : [(n & 127) | 128, ...varint(n >>> 7)]);
const field = (num: number, bytes: number[]): number[] => [...varint((num << 3) | 2), ...varint(bytes.length), ...bytes];
const utf8 = (t: string): number[] => [...Buffer.from(t, "utf8")];
/** A tile with one layer and one feature whose `key` attribute is `value`. */
function tileWith(key: string, value: string): Buffer {
  const feature = [...field(2, [0, 0]), 24, 1, ...field(4, [9, 0, 0])];
  const layer = [...field(1, utf8("wells")), ...field(2, feature), ...field(3, utf8(key)), ...field(4, field(1, utf8(value))), 120, 2];
  return Buffer.from(field(3, layer));
}
/** A recording entry as the app writes it: the answer's bytes in base64, and its content type. */
const entry = (route: string, type: string, body: Buffer | Uint8Array) => JSON.stringify({ route, params: {}, status: 200, headers: { "content-type": type }, body: Buffer.from(body).toString("base64"), ms: 5 });

describe("the media of the Strata docs pages", () => {
  test("without an engine recording the capture skips the engine comparison and keeps its committed files", () => {
    const steps = [{ id: "reg-zoom" }, { id: ENGINE_STEP }, { id: "agent-genie" }];
    const without = selectCapture({ steps, clips: CLIPS, withEngine: false });
    expect(without.steps.map((s) => s.id)).toEqual(["reg-zoom", "agent-genie"]);
    expect(without.clips.map((c) => c.id)).not.toContain("engine-compare");
    expect(without.clips).toHaveLength(CLIPS.length - 1);
    expect(without.kept).toEqual({ steps: [ENGINE_STEP], clips: ["engine-compare"] });
    const withIt = selectCapture({ steps, clips: CLIPS, withEngine: true });
    expect(withIt.steps).toEqual(steps);
    expect(withIt.clips).toEqual(CLIPS);
    expect(withIt.kept).toEqual({ steps: [], clips: [] });
  });

  test("the engine comparison's clip is the one clip on the engine step", () => {
    expect(CLIPS.filter((c) => c.step === ENGINE_STEP).map((c) => c.id)).toEqual(["engine-compare"]);
  });

  test("the guard finds a host, an email and a well operator, and passes plain text", () => {
    const ops = operatorNames();
    expect(ops.length).toBeGreaterThan(0);
    expect(forbiddenIn("open https://x.cloud.databricks.com/", ops)).not.toEqual([]);
    expect(forbiddenIn("write to someone@example.com", ops)).not.toEqual([]);
    expect(forbiddenIn(`Operator: ${ops[0].toLowerCase()}`, ops)).toEqual([ops[0]]);
    expect(forbiddenIn("Lease B: Pecos breaks · 3D terrain · 180,269,952,302 pixels", ops)).toEqual([]);
  });

  test("operatorNames reads the answers of a recording: JSON, an Arrow column and a vector tile", () => {
    const dir = mkdtempSync(path.join(tmpdir(), "strata-ops-"));
    try {
      writeFileSync(path.join(dir, "000000-a.json"), entry("/api/live/query/x", "application/json", Buffer.from(JSON.stringify({ rows: [{ operator: "Alpha Testco Drilling" }] }))));
      writeFileSync(path.join(dir, "000001-b.json"), entry("/api/analytics/query/y", "application/vnd.apache.arrow.stream", tableToIPC(tableFromArrays({ well_id: ["w1", "w2"], operator: ["BETA TESTCO ENERGY", "BETA TESTCO ENERGY"] }), "stream")));
      writeFileSync(path.join(dir, "000002-c.json"), entry("/api/tiles/rt/vector_basin/12/1/2", "application/vnd.mapbox-vector-tile", tileWith("operator", "Gamma Testco Midstream")));
      writeFileSync(path.join(dir, "000003-d.json"), entry("/api/tiles/rt/naip/14/1/2", "image/png", Buffer.from("operator Delta Testco Image")));
      expect(operatorNames([dir]).sort()).toEqual(["Alpha Testco Drilling", "BETA TESTCO ENERGY", "Gamma Testco Midstream"]);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test("operatorNames gives no names for an empty folder and throws for a missing one", () => {
    const dir = mkdtempSync(path.join(tmpdir(), "strata-ops-"));
    try {
      mkdirSync(path.join(dir, "inner"));
      expect(operatorNames([path.join(dir, "inner")])).toEqual([]);
      expect(() => operatorNames([path.join(dir, "missing")])).toThrow();
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test("every picture and clip the facts file names is on disk, and nothing else is there", () => {
    expect([...named].filter((f) => !existsSync(f)).map(rel)).toEqual([]);
    expect(media.filter((f) => !named.has(f)).map(rel)).toEqual([]);
  });

  test("a clip is at most 1.5 MB, a picture at most 250 KB, all of it at most 20 MB", () => {
    const over = media.flatMap((f) => {
      const size = statSync(f).size;
      const cap = f.endsWith(".webm") ? BUDGET.clip : BUDGET.image;
      return size > cap ? [`${rel(f)}: ${size} > ${cap}`] : [];
    });
    expect(over).toEqual([]);
    expect(media.reduce((k, f) => k + statSync(f).size, 0)).toBeLessThanOrEqual(BUDGET.total);
  });

  test("a WebP holds pixels only: no EXIF, XMP or colour profile", () => {
    for (const f of media.filter((x) => x.endsWith(".webp"))) {
      const buf = readFileSync(f);
      expect(buf.toString("latin1", 0, 4) + buf.toString("latin1", 8, 12), rel(f)).toBe("RIFFWEBP");
      expect(webpChunks(buf).filter((c) => !["VP8 ", "VP8L", "VP8X", "ALPH"].includes(c)), rel(f)).toEqual([]);
    }
  });

  test("a clip carries no date, no title and no encoder version", () => {
    for (const f of media.filter((x) => x.endsWith(".webm"))) {
      const info = infoOf(readFileSync(f));
      expect(info.map((e) => e.id).filter((id) => id === 0x4461 || id === 0x7ba9), `${rel(f)}: DateUTC or Title`).toEqual([]);
      for (const e of info.filter((x) => x.id === 0x4d80 || x.id === 0x5741)) expect(e.text, `${rel(f)}: app version`).not.toMatch(/\d/);
    }
  });

  test("no file names a host, a workspace id, an email, a local path or a well operator", () => {
    const ops = operatorNames();
    for (const f of media) {
      if (f.endsWith(".svg")) {
        const text = readFileSync(f, "utf8");
        expect(forbiddenIn(text, ops), rel(f)).toEqual([]);
        expect(text, rel(f)).not.toMatch(/<script|<foreignObject|href="\/|url\(http/i);
      } else {
        const text = readFileSync(f).toString("latin1");
        expect(BINARY.filter((r) => r.test(text)).map((r) => r.source), rel(f)).toEqual([]);
        expect(ops.filter((o) => text.includes(o)), rel(f)).toEqual([]);
      }
    }
  });

  test("the exported diagrams hold nothing that points at the app's drawer and count no engines in words", () => {
    for (const f of media.filter((x) => x.endsWith(".svg"))) {
      const text = readFileSync(f, "utf8");
      expect(text, rel(f)).not.toMatch(/drawer/i);
      expect(text, rel(f)).not.toMatch(/\b(?:one|two|three|four|five|six)\s+engines?\b/i);
    }
  });

  test("the pipeline diagram marks its drawer pointer data-docs-omit and counts no engines", () => {
    const html = renderToStaticMarkup(createElement(diagrams["pipeline-graph"], { reveal: 3, reveals: 4 }));
    const omitted = html.match(/<g[^>]*data-docs-omit[^>]*>[\s\S]*?<\/g><\/g><\/g>/)?.[0] ?? "";
    expect(omitted).toMatch(/drawer/i);
    expect(html.replace(omitted, "")).not.toMatch(/drawer/i);
    expect(html).not.toMatch(/\b(?:one|two|three|four|five|six)\s+engines?\b/i);
  });
});

describe("the picture of the minimized Genie Agent", () => {
  test("is taken on a map step, kept apart from the topic folders (which a full capture prunes), and described", () => {
    const step = acts.flatMap((a) => a.steps).find((s) => s.id === PILL_SHOT.step)!;
    expect(step.kind).toBe("map");
    expect(PILL_SHOT.file.startsWith("extras/")).toBe(true);
    expect(PILL_SHOT.alt).toMatch(/Genie Agent/);
    expect(CLIPS.find((c) => c.id === "agent-answer")!.alt).not.toMatch(/Show on map/);
  });
});

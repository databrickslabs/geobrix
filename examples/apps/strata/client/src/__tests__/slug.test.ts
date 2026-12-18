import { expect, test } from "vitest";
import { slug } from "../shell/slug";

test("a name in its link form: lower case, & as and, apostrophes dropped, other runs one dash, trimmed", () => {
  expect(slug("3D terrain")).toBe("3d-terrain");
  expect(slug("Imagery & slope")).toBe("imagery-and-slope");
  expect(slug("What's served")).toBe("whats-served");
  expect(slug("What’s served")).toBe("whats-served");
  expect(slug("  Basin to pad  ")).toBe("basin-to-pad");
  expect(slug("VARIANT payload")).toBe("variant-payload");
  expect(slug("Micro-relief")).toBe("micro-relief");
  expect(slug("--a--b--")).toBe("a-b");
  expect(slug("Where GeoBrix helps")).toBe("where-geobrix-helps");
  expect(slug("Engines")).toBe("engines");
  expect(slug("Café")).toBe("cafe");
  expect(slug("!!")).toBe("");
});

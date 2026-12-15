import { beforeEach } from "vitest";
import { tileCache } from "../map/tileCache";

// The tile protocols keep what they read in one cache for the page (map/tileCache.ts). A test starts without what the one before it read.
beforeEach(() => {
  tileCache.clear();
});

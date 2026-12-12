import { gunzipSync } from "node:zlib";

/** Tiles in a table or an archive may be gzip-compressed; the route serves them uncompressed. */
export function maybeGunzip(bytes: Uint8Array): Uint8Array {
  if (bytes.length > 2 && bytes[0] === 0x1f && bytes[1] === 0x8b) return new Uint8Array(gunzipSync(bytes));
  return bytes;
}

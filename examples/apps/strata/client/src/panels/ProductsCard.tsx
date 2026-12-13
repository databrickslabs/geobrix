import { useEffect, useState } from "react";
import { useStrata } from "../context";
import { useQuery } from "../queries/useQuery";
import type { Row } from "../queries/client";
import { fmtBytes } from "../scale/model";
import { HoodMark } from "../shell/hood";

/** The words for a lease and a kind of product. */
const LEASES: Record<string, string> = { hero: "Lease A", escarpment: "Lease B" };
const KINDS: Record<string, string> = { dem: "Elevation", naip: "Aerial photo" };
const label = (map: Record<string, string>, k: unknown): string => map[String(k)] ?? String(k).replace(/_/g, " ");

/** The products each lease has when it is made: a pair the table has no row for yet (the file is still being made) is listed as building, never as a link. */
export const EXPECTED: [string, string][] = [["hero", "dem"], ["hero", "naip"], ["escarpment", "dem"], ["escarpment", "naip"]];

/** The link a product is downloaded from: the lease and the kind only, never a path. */
export const productHref = (r: Row): string => `/api/products/${encodeURIComponent(String(r.aoi_name))}/${encodeURIComponent(String(r.kind))}`;

/** Where the file is within the products Volume: the lease and the kind, as the table names them. */
export const productPath = (r: Row): string => `products/${r.aoi_name}/${r.kind}.tif`;

/** What a product is, in a short line: the pixel, the CRS and the flight. */
export function productLine(r: Row): string {
  const px = r.pixel_size_m == null ? null : `${Number(r.pixel_size_m).toLocaleString("en-US", { maximumFractionDigits: 1 })} m pixel`;
  return [px, r.crs == null ? null : String(r.crs), r.vintage == null ? null : `${r.vintage} flight`].filter(Boolean).join(" · ");
}

/** Whether a download would work: a HEAD of the link answers (the server reads no bytes for it). A refusal or no answer at all is no. */
export type Probe = (href: string) => Promise<boolean>;
export const headProbe: Probe = async (href) => {
  try {
    return (await fetch(href, { method: "HEAD" })).ok;
  } catch {
    return false;
  }
};

export const NEEDS_CONNECTION = "Downloads need a live connection";

/**
 * The COGs of the two leases, each a direct download: the file is streamed from the Volume by the app, which looks the pair up in the table.
 * A link is offered only once the server has said the download would work; a room with no connection gets the sizes and where each file is,
 * and a plain sentence, never a link that fails without a word.
 */
export function ProductsCard({ probe = headProbe }: { probe?: Probe }) {
  const { queries, guard } = useStrata();
  const q = useQuery(queries, "aoi_products", undefined, guard);
  const [reach, setReach] = useState<Record<string, boolean | undefined>>({});
  const hrefs = q.rows.map(productHref).join("|");
  useEffect(() => {
    let live = true;
    setReach({});
    for (const r of q.rows) {
      const href = productHref(r);
      void probe(href).then((ok) => live && setReach((p) => ({ ...p, [href]: ok })));
    }
    return () => {
      live = false;
    };
    // The rows are named by their links.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [hrefs, probe]);
  const offline = q.rows.some((r) => reach[productHref(r)] === false);
  return (
    <aside className="card products-card hood-host" aria-label="The products of a lease" data-state={q.status} data-reach={offline ? "offline" : "ok"}>
      <HoodMark id="products" />
      <p className="kicker-sm">Products of a lease</p>
      <h2 className="monster-title">COGs, one click</h2>
      <ul className="products-list">
        {q.rows.map((r) => {
          const href = productHref(r);
          const size = fmtBytes(Number(r.bytes));
          const ok = reach[href];
          return (
            <li key={`${r.aoi_name}/${r.kind}`} data-product={`${r.aoi_name}/${r.kind}`} data-reach={ok === undefined ? "checking" : ok ? "ok" : "offline"}>
              <span className="product-name">
                {label(LEASES, r.aoi_name)} · {label(KINDS, r.kind)}
                <small>{productLine(r)}</small>
                {ok === false && <small className="product-path">{productPath(r)}</small>}
              </span>
              {ok ? (
                <a className="btn" href={href} download={`${r.aoi_name}_${r.kind}.tif`} aria-label={`Download the ${label(KINDS, r.kind).toLowerCase()} of ${label(LEASES, r.aoi_name)}, ${size}`}>
                  {size}
                </a>
              ) : (
                <span className="btn is-off" aria-disabled="true" title={ok === false ? NEEDS_CONNECTION : "Checking the connection"}>
                  {size}
                </span>
              )}
            </li>
          );
        })}
        {q.status === "ready" &&
          EXPECTED.filter(([a, k]) => !q.rows.some((r) => r.aoi_name === a && r.kind === k)).map(([a, k]) => (
            <li key={`${a}/${k}`} data-building={`${a}/${k}`}>
              <span className="product-name">
                {label(LEASES, a)} · {label(KINDS, k)}
                <small>being made</small>
              </span>
              <span className="btn is-off" aria-disabled="true">
                building
              </span>
            </li>
          ))}
      </ul>
      {offline && (
        <p className="panel-note" role="status" data-offline>
          {NEEDS_CONNECTION}
        </p>
      )}
      {q.status === "error" && <p className="panel-note">The products could not be read: {q.error}</p>}
    </aside>
  );
}

import { useStrata } from "../context";
import { useQuery } from "../queries/useQuery";
import type { Row } from "../queries/client";
import { fmtBytes } from "../scale/model";
import { HoodMark } from "../shell/hood";

/** The words for a lease and a kind of product. */
const LEASES: Record<string, string> = { hero: "Lease A", escarpment: "Lease B" };
const KINDS: Record<string, string> = { dem: "Elevation", naip: "Aerial photo" };
const label = (map: Record<string, string>, k: unknown): string => map[String(k)] ?? String(k).replace(/_/g, " ");

/** The link a product is downloaded from: the lease and the kind only, never a path. */
export const productHref = (r: Row): string => `/api/products/${encodeURIComponent(String(r.aoi_name))}/${encodeURIComponent(String(r.kind))}`;

/** What a product is, in a short line: the pixel, the CRS and the flight. */
export function productLine(r: Row): string {
  const px = r.pixel_size_m == null ? null : `${Number(r.pixel_size_m).toLocaleString("en-US", { maximumFractionDigits: 1 })} m pixel`;
  return [px, r.crs == null ? null : String(r.crs), r.vintage == null ? null : `${r.vintage} flight`].filter(Boolean).join(" · ");
}

/** The COGs of the two leases, each a direct download: the file is streamed from the Volume by the app, which looks the pair up in the table. */
export function ProductsCard() {
  const { queries, guard } = useStrata();
  const q = useQuery(queries, "aoi_products", undefined, guard);
  return (
    <aside className="card products-card hood-host" aria-label="The products of a lease" data-state={q.status}>
      <HoodMark id="products" />
      <p className="kicker-sm">Products of a lease</p>
      <h2 className="monster-title">COGs, one click</h2>
      <ul className="products-list">
        {q.rows.map((r) => (
          <li key={`${r.aoi_name}/${r.kind}`} data-product={`${r.aoi_name}/${r.kind}`}>
            <span className="product-name">
              {label(LEASES, r.aoi_name)} · {label(KINDS, r.kind)}
              <small>{productLine(r)}</small>
            </span>
            <a className="btn" href={productHref(r)} download={`${r.aoi_name}_${r.kind}.tif`} aria-label={`Download the ${label(KINDS, r.kind).toLowerCase()} of ${label(LEASES, r.aoi_name)}, ${fmtBytes(Number(r.bytes))}`}>
              {fmtBytes(Number(r.bytes))}
            </a>
          </li>
        ))}
      </ul>
      {q.status === "error" && <p className="panel-note">The products could not be read: {q.error}</p>}
    </aside>
  );
}

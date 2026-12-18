import type { ProductImageRef } from "./types";

/** The product screenshots in the build, by file name. */
export const PRODUCT_IMAGES: string[] = typeof __PRODUCT_IMAGES__ === "undefined" ? [] : __PRODUCT_IMAGES__;

/**
 * A screenshot of a Databricks product, in a drawer, labelled as the product's own. The file is the user's (client/public/img/<name>, 1600 x 900, nothing
 * of the workspace in it); until it is there a labelled placeholder stands where it goes: no request for a missing file, no broken image.
 */
export function ProductImage({ image, present = PRODUCT_IMAGES.includes(image.src.split("/").pop() ?? "") }: { image: ProductImageRef; present?: boolean }) {
  return (
    <figure className="product-image" data-state={present ? "image" : "placeholder"}>
      {present ? (
        <img src={`/img/${image.src}`} alt={image.alt} width={1600} height={900} loading="lazy" />
      ) : (
        <div className="product-placeholder" role="img" aria-label={`${image.label}: not added yet`}>
          {image.label}
        </div>
      )}
      <figcaption>{image.label}</figcaption>
    </figure>
  );
}

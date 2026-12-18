# Logos in the diagrams

Each file in `logos/` is the project's own asset, as published and unmodified. Apache Parquet has no logo here: its official logo is white and no official light-stage file exists, so the diagrams name Parquet in text. The diagrams use a logo only to point at that project. Each one is also a link to the project site, which is the use the foundations allow without asking. None of them is a product or endorsement claim.

| File | Used for | Source |
|------|----------|--------|
| `apache-iceberg.svg` | Apache Iceberg | https://iceberg.apache.org/assets/images/Iceberg-logo.svg |
| `delta-lake.svg` | Delta Lake, on the dark stage | `docs/src/assets/delta-lake-logo-dark.svg` in https://github.com/delta-io/delta |
| `delta-lake-light.svg` | Delta Lake, on the light stage | `docs/src/assets/delta-lake-logo-light.svg` in https://github.com/delta-io/delta |
| `geobrix.svg` | GeoBrix wordmark, on the light stage | `resources/images/brand/GeoBriX.svg` in https://github.com/databrickslabs/geobrix |
| `geobrix-reverse.svg` | GeoBrix wordmark, on the dark stage | `resources/images/brand/GeoBriX_reverse.svg` in the same repository |
| `geobrix-mark.svg` | GeoBrix mark | `resources/images/brand/GeoBriX_mark.svg` in the same repository |

No Databricks mark is used in the diagrams, so no Databricks brand file is copied. Spark has no logo here either.

## Brand guidance checked

- Apache Iceberg follows the ASF trademark policy: https://www.apache.org/foundation/marks/. A project logo may be used without permission only as a plain link to the project site, so the diagrams wrap it in a link to https://iceberg.apache.org/. The logo file is not recoloured or redrawn.
- Delta Lake is a Linux Foundation project: https://www.linuxfoundation.org/legal/trademark-usage. A logo may link to the project, and use must not state or imply endorsement. The diagrams link the logo to https://delta.io/.
- GeoBrix is this repository's own brand.

## Notices shown with the diagrams

- Apache Iceberg and Apache Parquet are trademarks of the Apache Software Foundation (Parquet appears by name only).
- Delta Lake is a Linux Foundation project.

## Rules for a new logo

1. Download the official file from the project and keep it byte for byte. Do not crop, recolour or downscale it.
2. Add a row above, with its source URL, and the brand guidance URL under the heading above.
3. Link it to the project site and show the trademark notice in the diagram legend.
4. Never copy screenshots or partner marks into this folder.

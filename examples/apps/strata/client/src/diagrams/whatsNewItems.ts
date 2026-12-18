// What is new for spatial data on Databricks: each item names a thing, says where it stands, and carries the public page that says so.
// The same pages are the `claims` of the `architecture-new` explainer (a test checks it), each with the date it was last read.

export interface NewItem {
  name: string;
  /** The status as the page words it. */
  status: string;
  what: string;
  /** The public documentation page. */
  source: string;
}

export const AVAILABLE: NewItem[] = [
  { name: "GEOMETRY type", status: "GA", what: "a native spatial type", source: "https://docs.databricks.com/aws/en/sql/language-manual/sql-ref-st-geospatial-functions" },
  { name: "ST_ and H3 functions", status: "Built in", what: "joins and aggregation in SQL", source: "https://docs.databricks.com/aws/en/sql/language-manual/sql-ref-h3-geospatial-functions" },
  { name: "Parquet read and write", status: "DBR 18", what: "native geometry and geography", source: "https://docs.databricks.com/aws/en/release-notes/runtime/18" },
  { name: "Delta and Iceberg v3", status: "Columns", what: "GEOMETRY and GEOGRAPHY in tables", source: "https://docs.databricks.com/aws/en/iceberg/iceberg-v3" },
  { name: "Zerobus Ingest", status: "Push", what: "straight into Delta tables", source: "https://docs.databricks.com/aws/en/ingestion/zerobus-overview" },
  { name: "Lakebase + PostGIS", status: "Postgres", what: "managed, with the PostGIS extension", source: "https://docs.databricks.com/aws/en/oltp/projects/extensions" },
];

export const PREVIEW: NewItem[] = [
  { name: "GEOGRAPHY type", status: "Public Preview", what: "a native type on the sphere", source: "https://docs.databricks.com/aws/en/sql/language-manual/sql-ref-st-geospatial-functions" },
  { name: "Lakehouse//RT", status: "Public Preview", what: "low-latency, high-concurrency SQL", source: "https://docs.databricks.com/aws/en/compute/sql-warehouse/real-time" },
  { name: "FILE type", status: "Beta", what: "a governed reference to a file", source: "https://docs.databricks.com/aws/en/sql/language-manual/data-types/file-type" },
];

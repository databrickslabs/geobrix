// Sends readings into Delta through the Zerobus TypeScript SDK, as the app's own service principal.
import type { ReplayLine } from "./source.js";

/** What one record looks like on the wire: the columns of telemetry_raw that the producer writes. */
export interface ZerobusRecord {
  gauge_id: string;
  /** Microseconds since the epoch, the TIMESTAMP encoding of the JSON record type. */
  ts: number;
  /** The reading as a JSON string, which lands in the VARIANT column. */
  payload: string;
  /** The send time, in microseconds since the epoch like `ts`. Zerobus refuses column defaults, so the producer writes it. */
  ingested_at: number;
}

export interface ZerobusStreamLike {
  send(record: ZerobusRecord): Promise<void>;
  flush?(): Promise<void>;
  close(): Promise<void>;
}

/** The seam the replay depends on: a fake in tests, the SDK in the app. */
export interface ZerobusLike {
  open(): Promise<ZerobusStreamLike>;
}

/**
 * A recorded reading as a record. The reading is sent as it arrives *now*: `ts` is the send time, so the freshness
 * counter (now minus the newest `ts`) means something, and the time the gauge recorded it stays in the payload as `source_ts`.
 * `ingested_at` is the same instant, in microseconds like `ts` (a JSON record's TIMESTAMP is a number, not ISO text): the
 * table cannot default it, so it is sent.
 */
export function toRecord(line: ReplayLine, nowMs: number): ZerobusRecord {
  return {
    gauge_id: line.gauge_id,
    ts: Math.round(nowMs * 1000),
    ingested_at: Math.round(nowMs * 1000),
    payload: JSON.stringify({
      value: line.value,
      unit: line.unit,
      parameter: line.parameter,
      lon: line.lon,
      lat: line.lat,
      site_name: line.site_name,
      source_ts: line.ts,
    }),
  };
}

export interface ZerobusConfig {
  /** `https://<workspace id>.zerobus.<region>.cloud.databricks.com` */
  endpoint: string;
  /** `https://<workspace host>` */
  workspaceUrl: string;
  /** `catalog.schema.telemetry_raw` */
  table: string;
  clientId: string;
  clientSecret: string;
}

interface SdkStream {
  ingestRecordOffset(payload: unknown): Promise<bigint>;
  flush(): Promise<void>;
  close(): Promise<void>;
}
interface SdkModule {
  ZerobusSdk: new (endpoint: string, workspaceUrl: string) => {
    createStream(table: { tableName: string }, id: string, secret: string, options?: { recordType?: number }): Promise<SdkStream>;
  };
}

/** RecordType.Json of the SDK. The enum is not imported: it is a const enum, which isolated modules cannot read. */
const RECORD_TYPE_JSON = 0;

/** The SDK is a native module: it is loaded on the first replay, so the server starts (and the tests run) without it. */
export function realZerobus(cfg: ZerobusConfig, load: () => Promise<unknown> = () => import("@databricks/zerobus-ingest-sdk")): ZerobusLike {
  return {
    async open() {
      const mod = (await load()) as SdkModule & { default?: SdkModule };
      const { ZerobusSdk } = mod.ZerobusSdk ? mod : (mod.default as SdkModule);
      const sdk = new ZerobusSdk(cfg.endpoint, cfg.workspaceUrl);
      // strata:snippet zerobus-send
      const stream = await sdk.createStream({ tableName: cfg.table }, cfg.clientId, cfg.clientSecret, { recordType: RECORD_TYPE_JSON });
      // A record is queued; the SDK acknowledges it in the background, and flush() waits for the rest.
      const send = (record: ZerobusRecord) => stream.ingestRecordOffset(record);
      // strata:end
      return {
        send: async (record) => void (await send(record)),
        flush: () => stream.flush(),
        close: () => stream.close(),
      };
    },
  };
}

export interface EndpointDeps {
  host: string;
  authHeaders: () => Promise<Headers>;
  fetch?: typeof fetch;
  /** STRATA_ZEROBUS_ENDPOINT: the whole endpoint, when it cannot be worked out. */
  override?: string;
}

/** An endpoint with its scheme: the SDK refuses a bare host name. */
export function withScheme(endpoint: string): string {
  const e = endpoint.trim().replace(/\/+$/, "");
  return /^https?:\/\//i.test(e) ? e : `https://${e}`;
}

/**
 * The Zerobus endpoint of the workspace the app runs in, asked of the workspace at runtime, not read from a file:
 * the workspace id is the `x-databricks-org-id` header of any API call, and the region is the metastore's.
 */
export async function resolveZerobusEndpoint(d: EndpointDeps): Promise<string> {
  if (d.override?.trim()) return withScheme(d.override);
  const doFetch = d.fetch ?? fetch;
  const me = await doFetch(`${d.host}/api/2.0/preview/scim/v2/Me`, { headers: await d.authHeaders() });
  const id = me.headers.get("x-databricks-org-id");
  if (!me.ok || !id) throw new Error("cannot read the workspace id; set STRATA_ZEROBUS_ENDPOINT");
  const ms = await doFetch(`${d.host}/api/2.1/unity-catalog/metastore_summary`, { headers: await d.authHeaders() });
  const region = ms.ok ? ((await ms.json()) as { region?: string }).region : undefined;
  if (!region) throw new Error("cannot read the workspace region; set STRATA_ZEROBUS_ENDPOINT");
  return `https://${id}.zerobus.${region}.cloud.databricks.com`;
}

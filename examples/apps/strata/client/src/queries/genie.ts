// Asking the Genie space through the AppKit genie plugin: POST /api/genie/default/messages answers with server-sent
// events, read with `connectSSE` of `@databricks/appkit-ui`, the same call genie_map makes.
import { connectSSE } from "@databricks/appkit-ui/js";

/** The events of the plugin's stream, as far as the agent panel reads them. */
export type GenieEvent =
  | { type: "message_start"; conversationId: string; messageId: string; spaceId: string }
  | { type: "status"; status: string }
  | {
      type: "message_result";
      message: {
        status: string;
        content: string;
        error?: string;
        attachments?: { query?: { title?: string; description?: string; query?: string }; text?: { content?: string }; suggestedQuestions?: string[] }[];
      };
    }
  | { type: "query_result"; data: { manifest: { schema: { columns: { name: string }[] } }; result: { data_array: (string | null)[][] } } }
  | { type: "error"; error: string }
  | { type: string };

export interface GenieAnswer {
  /** The conversation the answer belongs to: a follow-up asked with it continues that conversation. */
  conversationId?: string;
  /** The SQL Genie wrote. */
  sql?: string;
  /** What Genie says the query does. */
  description?: string;
  title?: string;
  text?: string;
  suggestedQuestions?: string[];
  columns: string[];
  rows: (string | null)[][];
  error?: string;
}

/** Folds the stream into one answer: the SQL, the words, and the table. */
export function summarize(events: GenieEvent[]): GenieAnswer {
  const err = events.find((e): e is Extract<GenieEvent, { type: "error" }> => e.type === "error");
  const result = events.find((e): e is Extract<GenieEvent, { type: "message_result" }> => e.type === "message_result");
  const query = events.find((e): e is Extract<GenieEvent, { type: "query_result" }> => e.type === "query_result");
  const att = result?.message.attachments ?? [];
  const q = att.find((a) => a.query)?.query;
  const start = events.find((e): e is Extract<GenieEvent, { type: "message_start" }> => e.type === "message_start");
  return {
    conversationId: start?.conversationId,
    sql: q?.query,
    description: q?.description,
    title: q?.title,
    text: att.find((a) => a.text?.content)?.text?.content ?? (result?.message.content || undefined),
    suggestedQuestions: att.find((a) => a.suggestedQuestions)?.suggestedQuestions,
    columns: query?.data.manifest.schema.columns.map((c) => c.name) ?? [],
    rows: query?.data.result.data_array ?? [],
    error: err?.error ?? result?.message.error,
  };
}

/** The stream reader of `@databricks/appkit-ui`, as far as the panel uses it: a seam, so a test can stand in a fake. */
export type ConnectSse = (options: {
  url: string;
  payload: { content: string; conversationId?: string };
  onMessage: (message: { id: string; data: string }) => Promise<void>;
  onError: (error: unknown) => void;
  signal?: AbortSignal;
  maxRetries: number;
}) => Promise<void>;

export interface AskOptions {
  connect?: ConnectSse;
  signal?: AbortSignal;
  /** Called with each status the stream reports, such as EXECUTING_QUERY. */
  onStatus?: (status: string) => void;
  /** Continue this conversation (a follow-up question); left out, the question opens a new one. */
  conversationId?: string;
}

/**
 * Sends the question and reads the stream to its end, with AppKit's `connectSSE` as genie_map does (no retry: asking
 * twice would be a second question). It reports a connection that failed, such as a space that is not connected.
 */
export async function askGenie(question: string, { connect = connectSSE as ConnectSse, signal, onStatus, conversationId }: AskOptions = {}): Promise<GenieAnswer> {
  const events: GenieEvent[] = [];
  let failure: unknown;
  await connect({
    url: "/api/genie/default/messages",
    // A new question sends only its words, so a recording of it still matches; a follow-up adds the conversation it continues.
    payload: conversationId ? { content: question, conversationId } : { content: question },
    maxRetries: 0,
    signal,
    onMessage: async (m) => {
      if (!m.data) return;
      try {
        const e = JSON.parse(m.data) as GenieEvent;
        events.push(e);
        if (e.type === "status" && "status" in e) onStatus?.(String(e.status));
      } catch {
        // A malformed event is skipped, as in genie_map.
      }
    },
    onError: (e) => {
      failure = e;
    },
  });
  // A stream that ended early after an answer is still an answer; one that never gave one is the failure.
  const answered = events.some((e) => e.type === "message_result" || e.type === "error");
  if (failure && !answered) {
    const msg = failure instanceof Error ? failure.message : String(failure);
    throw new Error(/HTTP 404/.test(msg) ? "the Genie space is not connected to this app" : /HTTP 409/.test(msg) ? "Recorded mode: this question was not sent. Press R to go live." : /HTTP \d+/.test(msg) ? `Genie answered ${msg.replace("HTTP ", "")}` : msg);
  }
  if (events.length === 0) throw new Error("Genie sent no answer");
  return summarize(events);
}

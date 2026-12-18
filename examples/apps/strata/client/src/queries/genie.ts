// Asking the Genie space through the AppKit genie plugin: POST /api/genie/default/messages answers with server-sent
// events, read with `connectSSE` of `@databricks/appkit-ui`.
import { connectSSE } from "@databricks/appkit-ui/js";

/** The events of the plugin's stream, as far as the Agent dock reads them. */
export type GenieEvent =
  | { type: "message_start"; conversationId: string; messageId: string; spaceId: string }
  | { type: "status"; status: string }
  | {
      type: "message_result";
      message: {
        status: string;
        content: string;
        error?: string;
        attachments?: { query?: { title?: string; description?: string; query?: string }; text?: { content?: string }; suggestedQuestions?: string[] | { questions?: string[] } }[];
      };
    }
  | {
      type: "query_result";
      attachmentId?: string;
      statementId?: string;
      data: { manifest: { schema: { columns: { name: string; type_name?: string }[] }; total_row_count?: number; truncated?: boolean }; result?: { data_array?: (string | null)[][] } };
    }
  | { type: "error"; error: string; code?: string }
  | { type: string };

/** One statement's result as Genie sent it: the columns with their types, every value as text, and what the manifest says of the size. */
export interface GenieResult {
  statementId?: string;
  columns: { name: string; type_name?: string }[];
  rows: (string | null)[][];
  /** How many rows the statement produced; more than `rows.length` when the answer was cut. */
  totalRows?: number;
  truncated?: boolean;
}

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
  /** The status of the message as Genie sent it, such as COMPLETED or FAILED. */
  status?: string;
  /** What went wrong, as a code to show (INTERNAL_ERROR, FAILED): never the text of the error, which may carry a stack or a host. */
  errorCode?: string;
  /** The columns and rows of the first statement: the table the panel shows. */
  columns: string[];
  rows: (string | null)[][];
  /** Every statement's result, in the order Genie sent them (the first is the table above); the map reads all of them. */
  results?: GenieResult[];
  /** The first statement's own count and cut, as its manifest says: the panel says so when the rows are not all of them. */
  totalRows?: number;
  truncated?: boolean;
  error?: string;
}

const CODE = /\b[A-Z][A-Z0-9]*(?:_[A-Z0-9]+)+\b/;

/** Statuses of a message that ended without an answer. */
const FAILED = new Set(["FAILED", "CANCELLED"]);

/** How long the dock waits for Genie, in all: a live answer takes 60 to 130 s, so this is past the slowest and still ends (3 min). The server's wait (`GENIE_TIMEOUT_MS`) is a little shorter, so its own TIMEOUT arrives first. */
export const GENIE_WAIT_MS = 180_000;

/**
 * The code of a failure: the code the stream gives (TIMEOUT), else the upper-case name in Genie's error (INTERNAL_ERROR), else TIMEOUT for an error that
 * says it timed out, else the message's status, else ERROR. Never the error's own words.
 */
export function errorCodeOf(error: string | undefined, status: string | undefined, code?: string): string {
  const named = (code && /^[A-Z][A-Z0-9_]*$/.test(code) ? code : undefined) ?? (error && (/^[A-Z][A-Z0-9_]*$/.test(error.trim()) ? error.trim() : CODE.exec(error)?.[0]));
  if (named) return named;
  if (error && /time[ds]?[ -]?out/i.test(error)) return "TIMEOUT";
  return status && FAILED.has(status) ? status : "ERROR";
}

/** What the panel says for an answer that failed, and nothing of the error's words. */
export function failureNote(a: Pick<GenieAnswer, "errorCode">): string {
  if (a.errorCode === "TIMEOUT") return `Genie did not answer in ${GENIE_WAIT_MS / 60_000} min. Ask again, or press R for the recorded answer.`;
  return `Genie could not answer (${a.errorCode ?? "ERROR"}). Ask again, or try another question.`;
}

/** The questions Genie suggests, as the plugin sends them (a list) or as the API names them (`{ questions }`). */
function suggestionsOf(a: { suggestedQuestions?: string[] | { questions?: string[] } } | undefined): string[] | undefined {
  const s = a?.suggestedQuestions;
  const list = Array.isArray(s) ? s : s?.questions;
  return list && list.length > 0 ? list : undefined;
}

/** Folds the stream into one answer: the SQL, the words, and the table. */
export function summarize(events: GenieEvent[]): GenieAnswer {
  const err = events.find((e): e is Extract<GenieEvent, { type: "error" }> => e.type === "error");
  const result = events.find((e): e is Extract<GenieEvent, { type: "message_result" }> => e.type === "message_result");
  const queries = events.filter((e): e is Extract<GenieEvent, { type: "query_result" }> => e.type === "query_result");
  const query = queries[0];
  const results: GenieResult[] = queries.map((e) => ({
    statementId: e.statementId,
    columns: e.data.manifest.schema.columns.map((c) => ({ name: c.name, type_name: c.type_name })),
    rows: e.data.result?.data_array ?? [],
    totalRows: e.data.manifest.total_row_count,
    truncated: e.data.manifest.truncated,
  }));
  const att = result?.message.attachments ?? [];
  const q = att.find((a) => a.query)?.query;
  const status = result?.message.status;
  // A message that FAILED is an error even where Genie names none.
  const error = err?.error ?? result?.message.error ?? (status && FAILED.has(status) ? status : undefined);
  const streamCode = err && "code" in err ? err.code : undefined;
  const start = events.find((e): e is Extract<GenieEvent, { type: "message_start" }> => e.type === "message_start");
  return {
    conversationId: start?.conversationId,
    sql: q?.query,
    description: q?.description,
    title: q?.title,
    text: att.find((a) => a.text?.content)?.text?.content ?? (result?.message.content || undefined),
    suggestedQuestions: suggestionsOf(att.find((a) => suggestionsOf(a))),
    status,
    columns: query?.data.manifest.schema.columns.map((c) => c.name) ?? [],
    rows: query?.data.result?.data_array ?? [],
    results,
    totalRows: results[0]?.totalRows,
    truncated: results[0]?.truncated,
    error,
    errorCode: error === undefined ? undefined : errorCodeOf(error, status, streamCode),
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
  /** How long the connection may take to open (`connectSSE` clears it once the response starts): the same wait, not its default. */
  timeout?: number;
}) => Promise<void>;

export interface AskOptions {
  connect?: ConnectSse;
  signal?: AbortSignal;
  /** Called with each status the stream reports, such as EXECUTING_QUERY. */
  onStatus?: (status: string) => void;
  /** Continue this conversation (a follow-up question); left out, the question opens a new one. */
  conversationId?: string;
  /** The note on the map area the question is asked for (`mapAreaNote`), sent after the question in the same message; left out, the question is its words alone, as the recordings hold it. */
  note?: string;
  /** The longest the question waits for its answer, in ms (default `GENIE_WAIT_MS`); a test gives a short one. */
  waitMs?: number;
}

/** What the panel shows while a question is out: Genie's own status where the stream gave one, and the seconds so far (`Writing the SQL… 42 s`). */
export function waitingNote(statusWords: string | null, elapsedMs: number): string {
  return `${statusWords ?? "Sending the question"}… ${Math.max(0, Math.floor(elapsedMs / 1000))} s`;
}

/**
 * Sends the question and reads the stream to its end, with AppKit's `connectSSE` (no retry: asking
 * twice would be a second question). It reports a connection that failed, such as a space that is not connected. A question
 * that is still unanswered after `waitMs` is stopped and answers TIMEOUT, even when its connection never settles; so does a stream that ended with no answer (a proxy cut it).
 */
export async function askGenie(question: string, { connect = connectSSE as ConnectSse, signal, onStatus, conversationId, note, waitMs = GENIE_WAIT_MS }: AskOptions = {}): Promise<GenieAnswer> {
  const events: GenieEvent[] = [];
  let failure: unknown;
  // The hard stop: it ends a Genie that hangs, whatever the server and the proxy do.
  const stop = new AbortController();
  let timedOut = false;
  const timer = setTimeout(() => {
    timedOut = true;
    stop.abort();
  }, waitMs);
  const onCaller = () => stop.abort();
  if (signal?.aborted) stop.abort();
  else signal?.addEventListener("abort", onCaller, { once: true });
  // The stop also frees the wait here: a connection that never settles (a socket that ignores the abort) cannot hold the question past its deadline.
  const stopped = new Promise<void>((resolve) => stop.signal.addEventListener("abort", () => resolve(), { once: true }));
  try {
    const open = connect({
      url: "/api/genie/default/messages",
      // A question with no note sends only its words, so a recording of it still matches; a follow-up adds the conversation it continues. The note goes in the
      // same message after a blank line: the genie plugin reads the message alone, so it is joined here, and the question the dock shows stays as typed.
      payload: { content: note ? `${question}\n\n${note}` : question, ...(conversationId ? { conversationId } : {}) },
      maxRetries: 0,
      timeout: waitMs,
      signal: stop.signal,
      onMessage: async (m) => {
        if (!m.data) return;
        try {
          const e = JSON.parse(m.data) as GenieEvent;
          events.push(e);
          if (e.type === "status" && "status" in e) onStatus?.(String(e.status));
        } catch {
          // A malformed event is skipped.
        }
      },
      onError: (e) => {
        failure = e;
      },
    });
    open.catch(() => {}); // a connection that fails after the stop has freed the wait is not an unhandled rejection
    await Promise.race([open, stopped]);
  } finally {
    clearTimeout(timer);
    signal?.removeEventListener("abort", onCaller);
  }
  // A stream that ended early after an answer is still an answer; one that never gave one is the failure.
  const answered = events.some((e) => e.type === "message_result" || e.type === "error");
  if (timedOut && !answered) return summarize([...events, { type: "error", error: "TIMEOUT", code: "TIMEOUT" }]);
  if (failure && !answered) {
    const msg = failure instanceof Error ? failure.message : String(failure);
    throw new Error(/HTTP 404/.test(msg) ? "the Genie space is not connected to this app" : /HTTP 409/.test(msg) ? "Recorded mode: this question was not sent. Press R to go live." : /HTTP \d+/.test(msg) ? `Genie answered ${msg.replace("HTTP ", "")}` : msg);
  }
  if (events.length === 0) throw new Error("Genie sent no answer");
  // The stream closed with Genie still working: no answer, and no word of why.
  if (!answered && !signal?.aborted) return summarize([...events, { type: "error", error: "STREAM_ENDED", code: "STREAM_ENDED" }]);
  return summarize(events);
}

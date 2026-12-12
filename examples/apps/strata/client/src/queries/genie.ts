// Asking the Genie space through the AppKit genie plugin: POST /api/genie/default/messages answers with server-sent events.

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

/** Splits the text read so far into whole events and what is left over. Each event is one or more `data:` lines. */
export function parseSse(buffer: string): { events: GenieEvent[]; rest: string } {
  const parts = buffer.replace(/\r\n/g, "\n").split("\n\n");
  const rest = parts.pop() ?? "";
  const events: GenieEvent[] = [];
  for (const part of parts) {
    const data = part
      .split("\n")
      .filter((l) => l.startsWith("data:"))
      .map((l) => l.slice(5).replace(/^ /, ""))
      .join("\n");
    if (!data) continue;
    try {
      events.push(JSON.parse(data) as GenieEvent);
    } catch {
      // A malformed event is skipped, as the AppKit client does.
    }
  }
  return { events, rest };
}

/** Folds the stream into one answer: the SQL, the words, and the table. */
export function summarize(events: GenieEvent[]): GenieAnswer {
  const err = events.find((e): e is Extract<GenieEvent, { type: "error" }> => e.type === "error");
  const result = events.find((e): e is Extract<GenieEvent, { type: "message_result" }> => e.type === "message_result");
  const query = events.find((e): e is Extract<GenieEvent, { type: "query_result" }> => e.type === "query_result");
  const att = result?.message.attachments ?? [];
  const q = att.find((a) => a.query)?.query;
  return {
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

export interface AskOptions {
  fetchFn?: typeof fetch;
  signal?: AbortSignal;
  /** Called with each status the stream reports, such as EXECUTING_QUERY. */
  onStatus?: (status: string) => void;
}

/** Sends the question and reads the stream to its end. */
export async function askGenie(question: string, { fetchFn = (...a) => fetch(...a), signal, onStatus }: AskOptions = {}): Promise<GenieAnswer> {
  const res = await fetchFn("/api/genie/default/messages", {
    method: "POST",
    headers: { "Content-Type": "application/json", Accept: "text/event-stream" },
    body: JSON.stringify({ content: question }),
    signal,
  });
  if (!res.ok || !res.body) throw new Error(res.status === 404 ? "the Genie space is not connected to this app" : `Genie answered ${res.status}`);
  const reader = res.body.getReader();
  const decoder = new TextDecoder();
  const events: GenieEvent[] = [];
  let buffer = "";
  for (;;) {
    const { done, value } = await reader.read();
    buffer += decoder.decode(value ?? new Uint8Array(), { stream: !done });
    const parsed = parseSse(done ? `${buffer}\n\n` : buffer);
    buffer = parsed.rest;
    for (const e of parsed.events) {
      events.push(e);
      if (e.type === "status" && "status" in e) onStatus?.(String(e.status));
    }
    if (done) break;
  }
  if (events.length === 0) throw new Error("Genie sent no answer");
  return summarize(events);
}

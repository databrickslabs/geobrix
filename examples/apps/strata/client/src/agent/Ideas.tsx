// The lists of ideas the dock opens over its chips: the Suggestions (the validated questions the map in view is about).
import type { AgentQuestion } from "../shell/types";
import { suggestHeader, type Suggestions } from "./questions";

export interface SuggestionsPanelProps {
  list: Suggestions;
  /** A question is out: none can be asked. */
  busy: boolean;
  onAsk: (q: AgentQuestion) => void;
}

export function SuggestionsPanel({ list, busy, onAsk }: SuggestionsPanelProps) {
  return (
    <div className="agent-ideas-panel" role="group" aria-label="Suggested questions" data-ideas="suggest">
      <p className="field-label agent-ideas-head">{list.items.length > 0 ? suggestHeader(list) : "No suggestion fits this map"}</p>
      {list.items.length === 0 ? (
        <p className="engine-note">None of the questions can be asked here now. Ask one of the chips, or type your own.</p>
      ) : (
        <ul className="agent-ideas">
          {list.items.map(({ question: q }) => (
            <li key={q.id}>
              <button type="button" className="agent-idea" data-suggest={q.id} disabled={busy} data-tip={`${q.text}\nAbout ${q.typical.replace(/^about /, "")}.`} aria-label={`${q.label}: ${q.text}`} onClick={() => onAsk(q)}>
                <span className="agent-idea-label">{q.label}</span>
                <span className="agent-idea-text">{q.text}</span>
              </button>
            </li>
          ))}
        </ul>
      )}
    </div>
  );
}

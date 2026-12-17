// Which of the dock's questions the recording in play holds: the Suggestions offer only those (a question it lacks is refused as not sent).
import { useEffect, useState, useSyncExternalStore } from "react";
import { fetchAskedQuestions, recording } from "../recording";

/** The texts among `texts` that the recording holds; null while it is not known, and in live mode (nothing is held off then). */
export function useRecordedQuestions(texts: string[]): ReadonlySet<string> | null {
  const rec = useSyncExternalStore(recording.subscribe, recording.get);
  const [held, setHeld] = useState<{ name: string; set: ReadonlySet<string> | null } | null>(null);
  const key = texts.join("\n");
  const name = rec.mode === "recorded" ? rec.name : null;
  useEffect(() => {
    if (!name) return setHeld(null);
    let live = true;
    void fetchAskedQuestions(name, texts).then((set) => {
      if (live) setHeld({ name, set });
    });
    return () => {
      live = false;
    };
    // `texts` is covered by `key`.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [name, key]);
  return name && held?.name === name ? held.set : null;
}

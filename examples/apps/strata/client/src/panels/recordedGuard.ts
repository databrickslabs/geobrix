import { useSyncExternalStore } from "react";
import { recording } from "../recording";

export const NOT_SENT_TITLE = "Recorded mode, and no recording to play: this would not be sent. Press R to go live.";

/**
 * The buttons that start the replay, burst the engines or save an AOI change something. In recorded mode with no recording
 * named nothing can answer them (the server would refuse them), so they are off, with the reason. With a recording named
 * they stay on: the server answers from it, or says it was not sent.
 */
export function useRecordedGuard(): { disabled: boolean; title: string | undefined } {
  const s = useSyncExternalStore(recording.subscribe, recording.get);
  const disabled = s.mode === "recorded" && s.name === null;
  return { disabled, title: disabled ? NOT_SENT_TITLE : undefined };
}

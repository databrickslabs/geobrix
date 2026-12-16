// The Genie step's panel until that step is a map step: the Genie Agent's conversation (agent/GenieConversation.tsx), with the map out of sight.
import { GenieConversation } from "../agent/GenieConversation";
import type { PanelProps } from "../registry";

export function Agent(_p: PanelProps) {
  return <GenieConversation stepId="agent-genie" />;
}

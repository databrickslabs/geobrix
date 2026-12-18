import type { ReactNode } from "react";

// Words wrapped in asterisks take the gradient.
export function splitHeadline(text: string): { text: string; accent: boolean }[] {
  return text
    .split("*")
    .map((t, i) => ({ text: t, accent: i % 2 === 1 }))
    .filter((p) => p.text !== "");
}

export function Headline({ text }: { text: string }): ReactNode {
  return splitHeadline(text).map((p, i) => (p.accent ? <span key={i}>{p.text}</span> : p.text));
}

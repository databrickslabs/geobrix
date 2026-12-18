// Closing the Zerobus stream before the process exits.
//
// AppKit's own SIGTERM handler closes the HTTP server and calls process.exit(0) as soon as it is done, which can be
// before the stream's last acknowledgements arrive. This handler starts the stop first and makes the exit wait for it,
// for at most `timeoutMs`, so the records still in flight are acknowledged or the wait ends.

export interface ProcessLike {
  prependOnceListener(signal: string, fn: () => void): unknown;
  exit: (code?: number) => never;
}

export function stopBeforeExit(proc: ProcessLike, stop: () => Promise<unknown>, timeoutMs = 5000, signals: string[] = ["SIGTERM", "SIGINT"]): void {
  const realExit = proc.exit.bind(proc);
  let waiting: Promise<void> | null = null;
  const onSignal = () => {
    if (waiting) return;
    waiting = Promise.race([stop().then(() => undefined, () => undefined), new Promise<void>((r) => setTimeout(r, timeoutMs).unref?.())]);
    // From here on, any exit waits for the stop (or the timeout).
    proc.exit = ((code?: number) => {
      void (waiting as Promise<void>).finally(() => realExit(code));
    }) as typeof proc.exit;
  };
  // Listeners run in the order they were added: ours must be first, ahead of AppKit's.
  for (const s of signals) proc.prependOnceListener(s, onSignal);
}

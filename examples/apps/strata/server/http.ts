// An error that carries the HTTP status a route answers with, and the one place routes turn errors into answers.
import type express from "express";

export class HttpError extends Error {
  constructor(
    message: string,
    readonly status: number,
  ) {
    super(message);
  }
}

/** A write refused because the run is read-only (local live without --allow-writes); the answer carries `readOnly: true` so the page can say so. */
export class ReadOnlyError extends HttpError {
  constructor(message: string) {
    super(message, 403);
  }
}

export function sendError(res: express.Response, e: unknown, fallbackStatus = 502): void {
  const status = e instanceof HttpError ? e.status : fallbackStatus;
  res.status(status).json({ error: e instanceof Error ? e.message : String(e), ...(e instanceof ReadOnlyError ? { readOnly: true } : {}) });
}

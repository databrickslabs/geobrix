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

export function sendError(res: express.Response, e: unknown, fallbackStatus = 502): void {
  const status = e instanceof HttpError ? e.status : fallbackStatus;
  res.status(status).json({ error: e instanceof Error ? e.message : String(e) });
}

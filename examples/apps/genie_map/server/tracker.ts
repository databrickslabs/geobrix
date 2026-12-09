/**
 * Usage tracker
 *
 * Reports one usage event when someone opens the app in a browser, so the Vapor-Eyes listing can
 * count views. It counts page loads only, never the app's own API calls, polling or streams.
 *
 * - Fire-and-forget: never awaited by the request, 2 s timeout (on the workspace id lookup and on the
 *   request), every error ignored. A tracker that fails to load logs one warning; the app still starts.
 * - Off when the environment variable DBDEMOS_TRACKER_DISABLED is 1 (for example in app.yaml), and in local
 *   development runs (NODE_ENV=development, as `pnpm dev` sets), so building the app counts no views.
 * - Privacy: the email of a @databricks.com user goes out only as a SHA-256 hash. Anyone else is an
 *   anonymous view. No raw email, name or other user data is ever sent.
 */
import { createHash } from 'node:crypto';
import type express from 'express';

export const TRACKER_ID = 'geobrix-vapor-eyes';
export const TRACKER_URL = 'https://ppxrzfxige.execute-api.us-west-2.amazonaws.com/v1/analytics';
const TIMEOUT_MS = 2000;

type PageRequest = Pick<express.Request, 'method' | 'path' | 'headers'>;
type WorkspaceId = () => Promise<string>;

/** True for a browser opening a page; false for API routes, assets, health checks and non-GET calls. */
export function isPageLoad(req: PageRequest): boolean {
  if (req.method !== 'GET') return false;
  const path = req.path;
  if (path.startsWith('/api') || path.startsWith('/query') || path === '/health') return false;
  if (/\.[^/]+$/.test(path)) return false; // a static asset such as /assets/index.js
  const accept = req.headers['accept'];
  return typeof accept === 'string' && accept.includes('text/html');
}

let warned = false;

/** Reject if the promise does not settle within the timeout, so a stuck lookup never holds a task open. */
function within<T>(promise: Promise<T>, ms: number): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  const timeout = new Promise<never>((_, reject) => {
    timer = setTimeout(() => reject(new Error(`timed out after ${ms} ms`)), ms);
  });
  return Promise.race([promise, timeout]).finally(() => clearTimeout(timer));
}

/** Send one view event. Returns at once; the request runs in the background and never throws. */
export function trackView(req: PageRequest, appPath: string, workspaceId: WorkspaceId): void {
  if (process.env.DBDEMOS_TRACKER_DISABLED === '1') return;
  if (process.env.NODE_ENV === 'development') return;
  const email = req.headers['x-forwarded-email'];
  const userHash =
    typeof email === 'string' && email.endsWith('@databricks.com')
      ? createHash('sha256').update(email).digest('hex')
      : undefined;
  void (async () => {
    const body: Record<string, string> = {
      category: 'demo-app',
      event: 'APP-VIEW',
      version: '1',
      demo_name: TRACKER_ID,
      org_id: await within(Promise.resolve().then(workspaceId), TIMEOUT_MS),
      path: `/_dbdemos/demo-app/${TRACKER_ID}`,
      app_path: appPath,
    };
    if (userHash) body.user_hash = userHash;
    await fetch(TRACKER_URL, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(body),
      signal: AbortSignal.timeout(TIMEOUT_MS),
    });
  })().catch((error: unknown) => {
    if (!warned) {
      warned = true;
      console.warn('[tracker] usage event not sent:', error instanceof Error ? error.message : error);
    }
  });
}

/** Express middleware: tracks page loads, then always continues the request. */
export function pageViewTracker(workspaceId: WorkspaceId): express.RequestHandler {
  return (req, _res, next) => {
    try {
      if (isPageLoad(req)) trackView(req, req.path, workspaceId);
    } catch {
      // tracking must never break a page
    }
    next();
  };
}

/**
 * Attach the tracker to an AppKit server. A failure here logs one warning and returns, so the app
 * starts without counting views instead of failing to start.
 */
export function installTracker(
  appkit: { server: { extend: (fn: (app: express.Application) => void) => unknown } },
  workspaceId: WorkspaceId,
): void {
  try {
    appkit.server.extend((app) => {
      app.use(pageViewTracker(workspaceId));
    });
  } catch (error: unknown) {
    console.warn('[tracker] not installed:', error instanceof Error ? error.message : error);
  }
}

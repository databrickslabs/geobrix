import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest';
import { createHash } from 'node:crypto';
import type express from 'express';
import { installTracker, isPageLoad, pageViewTracker, trackView, TRACKER_ID, TRACKER_URL } from '../../../server/tracker.js';

// Lives under client/ because vitest runs with root client/; it imports the server module directly.
// The tracker reports a usage event when someone opens the app. It must never count the app's own
// API calls, never send an email other than a hashed @databricks.com one, and never slow down or
// break a page (fire-and-forget, errors swallowed, off when DBDEMOS_TRACKER_DISABLED=1).
type Req = express.Request;
const req = (over: { method?: string; path?: string; email?: string; accept?: string } = {}) =>
  ({
    method: over.method ?? 'GET',
    path: over.path ?? '/',
    headers: {
      accept: over.accept ?? 'text/html,application/xhtml+xml',
      ...(over.email ? { 'x-forwarded-email': over.email } : {}),
    },
  }) as unknown as Req;
const sha256 = (s: string) => createHash('sha256').update(s).digest('hex');

let fetchMock: ReturnType<typeof vi.fn>;
beforeEach(() => {
  fetchMock = vi.fn().mockResolvedValue({ ok: true });
  vi.stubGlobal('fetch', fetchMock);
  delete process.env.DBDEMOS_TRACKER_DISABLED;
  vi.stubEnv('NODE_ENV', 'production');
});
afterEach(() => {
  vi.unstubAllEnvs();
  vi.unstubAllGlobals();
  vi.restoreAllMocks();
});

const sentBody = () => JSON.parse(fetchMock.mock.calls[0][1].body as string);

describe('trackView', () => {
  it('posts the view event with the listing id and workspace id', async () => {
    trackView(req(), '/', () => Promise.resolve('1234567890'));
    await vi.waitFor(() => expect(fetchMock).toHaveBeenCalledTimes(1));
    const [url, init] = fetchMock.mock.calls[0];
    expect(url).toBe(TRACKER_URL);
    expect(init.method).toBe('POST');
    expect(init.signal).toBeInstanceOf(AbortSignal);
    expect(sentBody()).toEqual({
      category: 'demo-app',
      event: 'APP-VIEW',
      version: '1',
      demo_name: 'geobrix-vapor-eyes',
      org_id: '1234567890',
      path: '/_dbdemos/demo-app/geobrix-vapor-eyes',
      app_path: '/',
    });
    expect(TRACKER_ID).toBe('geobrix-vapor-eyes');
  });

  it('sends nothing when DBDEMOS_TRACKER_DISABLED=1', async () => {
    process.env.DBDEMOS_TRACKER_DISABLED = '1';
    trackView(req({ email: 'a@databricks.com' }), '/', () => Promise.resolve('1'));
    await new Promise((r) => setTimeout(r, 20));
    expect(fetchMock).not.toHaveBeenCalled();
  });

  it('sends nothing in a local development run (NODE_ENV=development)', async () => {
    vi.stubEnv('NODE_ENV', 'development');
    trackView(req({ email: 'a@databricks.com' }), '/', () => Promise.resolve('1'));
    await new Promise((r) => setTimeout(r, 20));
    expect(fetchMock).not.toHaveBeenCalled();
  });

  it('hashes the email of a databricks.com user', async () => {
    trackView(req({ email: 'jane.doe@databricks.com' }), '/', () => Promise.resolve('1'));
    await vi.waitFor(() => expect(fetchMock).toHaveBeenCalled());
    expect(sentBody().user_hash).toBe(sha256('jane.doe@databricks.com'));
    expect(JSON.stringify(sentBody())).not.toContain('jane.doe');
  });

  it('counts anyone else as an anonymous view and never sends their email', async () => {
    trackView(req({ email: 'someone@example.com' }), '/', () => Promise.resolve('1'));
    await vi.waitFor(() => expect(fetchMock).toHaveBeenCalled());
    expect(sentBody()).not.toHaveProperty('user_hash');
    expect(JSON.stringify(sentBody())).not.toContain('someone');
    expect(JSON.stringify(sentBody())).not.toContain('example.com');
  });

  it('counts a view with no forwarded email as anonymous', async () => {
    trackView(req(), '/', () => Promise.resolve('1'));
    await vi.waitFor(() => expect(fetchMock).toHaveBeenCalled());
    expect(sentBody()).not.toHaveProperty('user_hash');
  });

  it('does not match a look-alike domain', async () => {
    trackView(req({ email: 'x@evil-databricks.com.example.org' }), '/', () => Promise.resolve('1'));
    trackView(req({ email: 'x@notdatabricks.com' }), '/', () => Promise.resolve('1'));
    await vi.waitFor(() => expect(fetchMock).toHaveBeenCalledTimes(2));
    for (const [, init] of fetchMock.mock.calls) expect(JSON.parse(init.body)).not.toHaveProperty('user_hash');
  });

  it('swallows a failing request without throwing or rejecting', async () => {
    fetchMock.mockRejectedValue(new Error('network down'));
    const unhandled = vi.fn();
    process.on('unhandledRejection', unhandled);
    expect(() => trackView(req(), '/', () => Promise.resolve('1'))).not.toThrow();
    await new Promise((r) => setTimeout(r, 20));
    process.off('unhandledRejection', unhandled);
    expect(fetchMock).toHaveBeenCalledTimes(1);
    expect(unhandled).not.toHaveBeenCalled();
  });

  it('swallows a fetch that throws synchronously', () => {
    fetchMock.mockImplementation(() => {
      throw new Error('boom');
    });
    expect(() => trackView(req(), '/', () => Promise.resolve('1'))).not.toThrow();
  });

  it('skips the event, without throwing, when the workspace id is unavailable', async () => {
    vi.spyOn(console, 'warn').mockImplementation(() => {});
    trackView(req(), '/', () => Promise.reject(new Error('no workspace')));
    await new Promise((r) => setTimeout(r, 20));
    expect(fetchMock).not.toHaveBeenCalled();
  });

  it('gives up on a slow workspace id after the same 2 s timeout', async () => {
    vi.useFakeTimers();
    try {
      vi.spyOn(console, 'warn').mockImplementation(() => {});
      // The id would arrive at 3 s; the tracker must have given up at 2 s, so nothing is ever sent.
      trackView(req(), '/', () => new Promise<string>((resolve) => setTimeout(() => resolve('late'), 3000)));
      await vi.advanceTimersByTimeAsync(1999);
      expect(fetchMock).not.toHaveBeenCalled();
      await vi.advanceTimersByTimeAsync(5000);
      expect(fetchMock).not.toHaveBeenCalled();
    } finally {
      vi.useRealTimers();
    }
  });

  it('still sends when the workspace id arrives inside the timeout', async () => {
    vi.useFakeTimers();
    try {
      trackView(req(), '/', () => new Promise<string>((resolve) => setTimeout(() => resolve('42'), 1000)));
      await vi.advanceTimersByTimeAsync(1100);
      expect(fetchMock).toHaveBeenCalledTimes(1);
      expect(JSON.parse(fetchMock.mock.calls[0][1].body).org_id).toBe('42');
    } finally {
      vi.useRealTimers();
    }
  });

  it('skips the event when the workspace id lookup throws synchronously', async () => {
    vi.spyOn(console, 'warn').mockImplementation(() => {});
    expect(() =>
      trackView(req(), '/', () => {
        throw new Error('context not ready');
      }),
    ).not.toThrow();
    await new Promise((r) => setTimeout(r, 20));
    expect(fetchMock).not.toHaveBeenCalled();
  });

  it('does not wait for the request: it returns before fetch resolves', () => {
    fetchMock.mockReturnValue(new Promise(() => {}));
    const result = trackView(req(), '/', () => Promise.resolve('1'));
    expect(result).toBeUndefined();
  });
});

describe('isPageLoad', () => {
  it.each(['/', '/map', '/some/deep/route'])('counts a browser opening %s', (path) => {
    expect(isPageLoad(req({ path }))).toBe(true);
  });

  it.each(['/api/analytics/query/hotspot_h3', '/api/genie/default/messages', '/api/custom/llm/chat/completions', '/query/x'])(
    'ignores the app API route %s',
    (path) => {
      expect(isPageLoad(req({ path }))).toBe(false);
      expect(isPageLoad(req({ path, accept: 'text/event-stream' }))).toBe(false);
    },
  );

  it('ignores health checks, static assets and non-GET calls', () => {
    expect(isPageLoad(req({ path: '/health' }))).toBe(false);
    expect(isPageLoad(req({ path: '/assets/index-abc.js', accept: '*/*' }))).toBe(false);
    expect(isPageLoad(req({ path: '/favicon.ico' }))).toBe(false);
    expect(isPageLoad(req({ method: 'POST' }))).toBe(false);
    expect(isPageLoad(req({ method: 'HEAD' }))).toBe(false);
  });

  it('ignores a fetch or poll that does not ask for HTML', () => {
    expect(isPageLoad(req({ accept: 'application/json' }))).toBe(false);
    expect(isPageLoad(req({ accept: '*/*' }))).toBe(false);
  });
});

describe('pageViewTracker middleware', () => {
  const run = (r: Req) => {
    const next = vi.fn();
    pageViewTracker(() => Promise.resolve('42'))(r, {} as never, next);
    return next;
  };

  it('tracks a page load and always continues the request', async () => {
    const next = run(req({ path: '/map' }));
    expect(next).toHaveBeenCalledTimes(1);
    await vi.waitFor(() => expect(fetchMock).toHaveBeenCalledTimes(1));
    expect(sentBody().app_path).toBe('/map');
  });

  it('does not track API routes but still continues the request', async () => {
    const next = run(req({ path: '/api/analytics/query/wells_h3', accept: 'application/json' }));
    expect(next).toHaveBeenCalledTimes(1);
    await new Promise((r) => setTimeout(r, 20));
    expect(fetchMock).not.toHaveBeenCalled();
  });

  it('continues the request when the tracker itself fails', () => {
    fetchMock.mockImplementation(() => {
      throw new Error('boom');
    });
    const next = vi.fn();
    const bad = pageViewTracker(() => {
      throw new Error('context not ready');
    });
    bad(req(), {} as never, next);
    expect(next).toHaveBeenCalledTimes(1);
  });
});

describe('installTracker', () => {
  it('adds the middleware to the server', () => {
    const use = vi.fn();
    const extend = vi.fn((fn: (app: { use: typeof use }) => void) => fn({ use }));
    installTracker({ server: { extend } } as never, () => Promise.resolve('1'));
    expect(extend).toHaveBeenCalledTimes(1);
    expect(use).toHaveBeenCalledTimes(1);
    expect(typeof use.mock.calls[0][0]).toBe('function');
  });

  it('logs one warning and does not throw when the server cannot be extended', () => {
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
    const extend = vi.fn(() => {
      throw new Error('server plugin missing');
    });
    expect(() => installTracker({ server: { extend } } as never, () => Promise.resolve('1'))).not.toThrow();
    expect(warn).toHaveBeenCalledTimes(1);
    expect(String(warn.mock.calls[0][0])).toContain('[tracker]');
  });

  it('does not throw when the AppKit object has no server', () => {
    vi.spyOn(console, 'warn').mockImplementation(() => {});
    expect(() => installTracker({} as never, () => Promise.resolve('1'))).not.toThrow();
  });
});

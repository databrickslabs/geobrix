import { createApp, server, analytics, genie, getExecutionContext } from '@databricks/appkit';
// Explicit .js extension: the compiled output is ESM ("type":"module") and Node's
// ESM loader requires extensions on relative imports at runtime. tsc (module:
// ESNext) emits this path verbatim, so it must already carry .js.
import { customRoutes } from './routes/custom-plugin.js';
import { installTracker } from './tracker.js';

// DATABRICKS_APP_PORT is injected by the Databricks Apps runtime in production.
// Fall back to PORT (set to 3000 in .env) for local development.
const PORT = Number(process.env.DATABRICKS_APP_PORT || process.env.PORT) || 3000;
const GENIE_SPACE_ID = process.env.DATABRICKS_GENIE_SPACE_ID;

if (!GENIE_SPACE_ID) {
  console.warn('[server] DATABRICKS_GENIE_SPACE_ID is not set; genie plugin will be disabled');
}

// Create AppKit server with plugins:
// - /api/analytics/query/:query_key      SQL queries from config/queries/
// - /api/genie/default/messages           Databricks AI/BI Genie (SSE)
// - /api/custom/llm/chat/completions      OpenAI-compat pass-through to AI Gateway
//                                         (required for openassistant's useAssistant)
// No AppKit serving() plugin: it targets a serving endpoint and demands a
// serving_endpoint resource, while the assistant calls a Unity Catalog model
// service through the custom route above.
createApp({
  plugins: [
    // staticPath bypasses AppKit's built-in Vite in dev. Frontend runs on
    // :5173 (proxies /api here); in prod dist/client is served directly.
    server({ port: PORT, staticPath: 'dist/client' }),
    analytics({}),
    ...(GENIE_SPACE_ID ? [genie({ spaces: { default: GENIE_SPACE_ID } })] : []),
    customRoutes({}),
  ],
  // Count page loads for the Vapor-Eyes listing (off with DBDEMOS_TRACKER_DISABLED=1; see README).
  // AppKit already resolved the workspace id for its service context, so it costs no extra call.
  // A tracker failure logs one warning and the server still starts.
  onPluginsReady(appkit) {
    try {
      installTracker(appkit, () => getExecutionContext().workspaceId);
    } catch (error: unknown) {
      console.warn('[tracker] not installed:', error instanceof Error ? error.message : error);
    }
  },
}).then(() => {
  console.log(`🚀 AppKit server listening on http://localhost:${PORT}`);
  console.log(`   Analytics:  /api/analytics/query/:key`);
  console.log(`   LLM Proxy:  /api/custom/llm/chat/completions`);
  if (GENIE_SPACE_ID) {
    console.log(`   Genie:      /api/genie/default/messages`);
  }
});

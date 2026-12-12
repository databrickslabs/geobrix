import { createApp, server, analytics, genie } from '@databricks/appkit';

// DATABRICKS_APP_PORT is injected by the Databricks Apps runtime in production.
// Fall back to PORT for local development.
const PORT = Number(process.env.DATABRICKS_APP_PORT || process.env.PORT) || 3000;
const GENIE_SPACE_ID = process.env.DATABRICKS_GENIE_SPACE_ID;

if (!GENIE_SPACE_ID) {
  console.warn('[server] DATABRICKS_GENIE_SPACE_ID is not set; the genie plugin is disabled');
}

// - /api/analytics/query/:query_key   SQL queries from config/queries/
// - /api/genie/default/messages        Databricks AI/BI Genie (SSE)
createApp({
  plugins: [
    // staticPath bypasses AppKit's built-in Vite in dev: the client runs on :5173
    // and proxies /api here. In production dist/client is served directly.
    server({ port: PORT, staticPath: 'dist/client' }),
    analytics({}),
    ...(GENIE_SPACE_ID ? [genie({ spaces: { default: GENIE_SPACE_ID } })] : []),
  ],
}).then(() => {
  console.log(`AppKit server listening on http://localhost:${PORT}`);
  console.log('   Analytics:  /api/analytics/query/:key');
  if (GENIE_SPACE_ID) {
    console.log('   Genie:      /api/genie/default/messages');
  }
});

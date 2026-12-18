import { loadEnv } from 'vite';
import { defineConfig } from 'vitest/config';
import react from '@vitejs/plugin-react';
import fs from 'node:fs';
import path from 'path';
import { actsProblems } from './scripts/checkActs';

export default defineConfig(({ mode }) => {
  const env = loadEnv(mode, process.cwd(), '');

  return {
    plugins: [
      react(),
      {
        // A bad act script (a step with no seconds, minutes that do not add up) fails the build, so it never ships.
        name: 'strata-check-acts',
        apply: 'build',
        buildStart() {
          const problems = actsProblems(__dirname);
          if (problems.length > 0) this.error(`content/acts.yaml has ${problems.length} problem${problems.length === 1 ? '' : 's'}:\n- ${problems.join('\n- ')}`);
        },
      },
    ],
    root: 'client',
    // The product screenshots the user has put in client/public/img (the Lakeflow graph): a drawer shows one only when it is there, and a labelled placeholder until then.
    define: { __PRODUCT_IMAGES__: JSON.stringify(fs.existsSync(path.resolve(__dirname, 'client/public/img')) ? fs.readdirSync(path.resolve(__dirname, 'client/public/img')).filter((f) => f.endsWith('.png')) : []) },
    envDir: __dirname,
    resolve: {
      alias: {
        '@': path.resolve(__dirname, './client/src'),
      },
    },
    server: {
      // STRATA_CLIENT_PORT puts a second client beside the fixture one (gbx-app-dev.sh --live: 5174); that port is exact, never the next free one.
      port: Number(env.STRATA_CLIENT_PORT) || 5173,
      strictPort: Boolean(env.STRATA_CLIENT_PORT),
      fs: { allow: [__dirname] },
      proxy: {
        '/api': {
          target: `http://localhost:${env.PORT || '3000'}`,
          changeOrigin: true,
        },
      },
    },
    // MapLibre 6 starts its worker from a URL inside the package; the dependency optimizer would drop that file.
    optimizeDeps: { exclude: ['maplibre-gl'] },
    build: {
      outDir: '../dist/client',
      emptyOutDir: true,
    },
    test: {
      root: __dirname,
      include: ['client/src/**/*.test.{ts,tsx}', 'server/**/*.test.ts'],
      environment: 'node',
      // The tile protocols keep the tiles they read in one cache for the page; a test starts without what the last one read.
      setupFiles: ['./client/src/__tests__/setup.ts'],
    },
  };
});

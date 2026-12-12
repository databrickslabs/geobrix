import { loadEnv } from 'vite';
import { defineConfig } from 'vitest/config';
import react from '@vitejs/plugin-react';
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
    envDir: __dirname,
    resolve: {
      alias: {
        '@': path.resolve(__dirname, './client/src'),
      },
    },
    server: {
      port: 5173,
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
    },
  };
});

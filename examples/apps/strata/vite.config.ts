import { loadEnv } from 'vite';
import { defineConfig } from 'vitest/config';
import react from '@vitejs/plugin-react';
import path from 'path';

export default defineConfig(({ mode }) => {
  const env = loadEnv(mode, process.cwd(), '');

  return {
    plugins: [react()],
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
    build: {
      outDir: '../dist/client',
      emptyOutDir: true,
    },
    test: {
      root: __dirname,
      include: ['client/src/**/*.test.ts'],
      environment: 'node',
    },
  };
});

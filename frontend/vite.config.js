import { defineConfig } from 'vite';
import react from '@vitejs/plugin-react';

export default defineConfig({
  plugins: [react()],
  // SPA fallback for deep links in dev preview (nginx handles prod)
  server: { port: 5173, host: true }
});

// Config only from build-time env (VITE_*), injected via docker-compose build args.
// No runtime fallback, no defaults.

export const CONFIG = {
  AUTH_URL:   import.meta.env.VITE_AUTH_URL,
  TODO_URL:   import.meta.env.VITE_TODO_URL,
  REPORT_URL: import.meta.env.VITE_REPORT_URL,
  ADMIN_URL:  import.meta.env.VITE_ADMIN_URL,
  BACKEND_VERSION_PREFIX: import.meta.env.VITE_BACKEND_VERSION_PREFIX
};

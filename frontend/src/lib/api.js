import axios from 'axios';
import { CONFIG } from './config';

let isRefreshing = false;
let refreshWaitlist = [];

function onRefreshed(newAccess) {
  refreshWaitlist.forEach(cb => cb(newAccess));
  refreshWaitlist = [];
}

export function createClient(baseURL, getTokens, setTokens, logout) {
  const client = axios.create({ baseURL, timeout: 3000 });

  client.interceptors.request.use((config) => {
    const { accessToken } = getTokens();
    if (accessToken) {
      config.headers = { ...(config.headers || {}), Authorization: `Bearer ${accessToken}` };
    }
    return config;
  });

  client.interceptors.response.use(
    r => r,
    async (error) => {
      const original = error.config || {};
      // Skip refresh for auth endpoints themselves
      const isAuthBase = baseURL === CONFIG.AUTH_URL;
      const status = error?.response?.status;

      if (!isAuthBase && status === 401 && !original.__retry) {
        original.__retry = true;

        const { refreshToken } = getTokens();
        if (!refreshToken) {
          logout();
          return Promise.reject(error);
        }

        if (isRefreshing) {
          // queue the request until refresh completes
          return new Promise((resolve, reject) => {
            refreshWaitlist.push((newAccess) => {
              if (!newAccess) return reject(error);
              original.headers = { ...(original.headers || {}), Authorization: `Bearer ${newAccess}` };
              resolve(client(original));
            });
          });
        }

        try {
          isRefreshing = true;
          const res = await axios.post(`${CONFIG.AUTH_URL}/api/auth/refresh`, { refresh_token: refreshToken }, { timeout: 3000 });
          const newAccess = res.data?.access_token;
          const newRefresh = res.data?.refresh_token || refreshToken;
          if (!newAccess) throw new Error('refresh_failed');
          setTokens({ accessToken: newAccess, refreshToken: newRefresh });
          onRefreshed(`Bearer ${newAccess}`);
          original.headers = { ...(original.headers || {}), Authorization: `Bearer ${newAccess}` };
          return client(original);
        } catch (e) {
          onRefreshed(null);
          logout();
          return Promise.reject(e);
        } finally {
          isRefreshing = false;
        }
      }

      return Promise.reject(error);
    }
  );

  return client;
}

// Export clients for services
export function serviceClients(getTokens, setTokens, logout) {
  return {
    auth: createClient(CONFIG.AUTH_URL, getTokens, setTokens, logout),
    todo: createClient(CONFIG.TODO_URL, getTokens, setTokens, logout),
    report: createClient(CONFIG.REPORT_URL, getTokens, setTokens, logout),
    admin: createClient(CONFIG.ADMIN_URL, getTokens, setTokens, logout)
  };
}

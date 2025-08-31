import { create } from 'zustand';
import { CONFIG } from '../lib/config';
import axios from 'axios';

const LS_KEY = 'a1_tokens';

function readLS() {
  try { return JSON.parse(localStorage.getItem(LS_KEY) || '{}'); } catch { return {}; }
}
function writeLS(v) {
  try { localStorage.setItem(LS_KEY, JSON.stringify(v || {})); } catch {}
}

export const useAuth = create((set, get) => ({
  user: null,
  accessToken: readLS().accessToken || null,
  refreshToken: readLS().refreshToken || null,
  role: null,
  loading: false,
  error: null,

  getTokens: () => ({ accessToken: get().accessToken, refreshToken: get().refreshToken }),
  setTokens: ({ accessToken, refreshToken }) => {
    writeLS({ accessToken, refreshToken });
    set({ accessToken, refreshToken });
  },

  logout: async () => {
    const { accessToken, refreshToken } = get();
    try {
      if (accessToken && refreshToken) {
        await axios.post(`${CONFIG.AUTH_URL}/api/auth/logout`, { refresh_token: refreshToken }, {
          headers: { Authorization: `Bearer ${accessToken}` }, timeout: 3000
        });
      }
    } catch { /* ignore */ }
    writeLS({});
    set({ user: null, role: null, accessToken: null, refreshToken: null });
  },

  login: async (email, password) => {
    set({ loading: true, error: null });
    try {
      const r = await axios.post(`${CONFIG.AUTH_URL}/api/auth/login`, { email, password }, { timeout: 3000 });
      const accessToken = r.data?.access_token;
      const refreshToken = r.data?.refresh_token;
      if (!accessToken) throw new Error('No access token');
      writeLS({ accessToken, refreshToken });
      set({ accessToken, refreshToken });
      await get().me(); // fetch user
    } catch (e) {
      set({ error: e?.response?.data || e.message });
      throw e;
    } finally {
      set({ loading: false });
    }
  },

  register: async (email, password, role = 'user') => {
    set({ loading: true, error: null });
    try {
      await axios.post(`${CONFIG.AUTH_URL}/api/auth/register`, { email, password, role }, { timeout: 3000 });
      await get().login(email, password);
    } catch (e) {
      set({ error: e?.response?.data || e.message });
      throw e;
    } finally {
      set({ loading: false });
    }
  },

  me: async () => {
    const { accessToken } = get();
    if (!accessToken) return;
    const r = await axios.get(`${CONFIG.AUTH_URL}/api/auth/me`, {
      headers: { Authorization: `Bearer ${accessToken}` }, timeout: 3000
    });
    set({ user: r.data, role: r.data?.role || 'user' });
  }
}));

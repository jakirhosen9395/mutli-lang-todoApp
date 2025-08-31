import { useEffect, useState } from 'react';
import { CONFIG } from '../lib/config';
import { fetchWithRetry } from '../lib/fetchWithRetry';
import { Activity, CheckCircle2, AlertTriangle, XCircle } from 'lucide-react';

const initial = {
  auth: { status: 'unknown', version: null, mismatch: false },
  todo: { status: 'unknown', version: null, mismatch: false },
  report: { status: 'unknown', version: null, mismatch: false },
  admin: { status: 'unknown', version: null, mismatch: false }
};

function pillStyle(status, mismatch=false) {
  if (status === 'ok' && !mismatch) return 'bg-green-100 text-green-700';
  if (status === 'ok' && mismatch) return 'bg-amber-100 text-amber-700';
  if (status === 'unknown') return 'bg-slate-100 text-slate-600';
  return 'bg-red-100 text-red-700';
}

function Pill({ label, info }) {
  const Icon = info.status === 'ok'
    ? (info.mismatch ? AlertTriangle : CheckCircle2)
    : (info.status === 'unknown' ? Activity : XCircle);
  return (
    <div className={`pill ${pillStyle(info.status, info.mismatch)}`}>
      <Icon className="h-4 w-4" />
      <span>{label}</span>
      {info.version && <span className="ml-1 opacity-70">v{info.version}</span>}
      {info.mismatch && <span className="ml-1">⚠️</span>}
    </div>
  );
}

export default function HealthPills() {
  const [state, setState] = useState(initial);

  async function checkAll() {
    const pref = CONFIG.BACKEND_VERSION_PREFIX || '1.';
    const next = { ...initial };

    // Auth /health
    try {
      const r = await fetchWithRetry(`${CONFIG.AUTH_URL}/health`, { timeout: 3000 });
      const j = await r.json();
      next.auth.status = (j?.status === 'ok') ? 'ok' : 'down';
      next.auth.version = j?.version || null;
      next.auth.mismatch = !!(j?.version && !j.version.startsWith(pref));
    } catch { next.auth.status = 'down'; }

    // Todo /health
    try {
      const r = await fetchWithRetry(`${CONFIG.TODO_URL}/health`, { timeout: 3000 });
      const j = await r.json();
      next.todo.status = (j?.status === 'ok') ? 'ok' : 'down';
      next.todo.version = j?.version || null;
      next.todo.mismatch = !!(j?.version && !j.version.startsWith(pref));
    } catch { next.todo.status = 'down'; }

    // Report /health
    try {
      const r = await fetchWithRetry(`${CONFIG.REPORT_URL}/health`, { timeout: 3000 });
      const j = await r.json();
      next.report.status = (j?.status === 'ok') ? 'ok' : 'down';
      next.report.version = j?.version || null;
      next.report.mismatch = !!(j?.version && !j.version.startsWith(pref));
    } catch { next.report.status = 'down'; }

    // Admin /healthz (no version)
    try {
      const r = await fetchWithRetry(`${CONFIG.ADMIN_URL}/healthz`, { timeout: 3000 });
      const j = await r.json();
      next.admin.status = (j?.ok === true) ? 'ok' : 'down';
      next.admin.version = null;
      next.admin.mismatch = false;
    } catch { next.admin.status = 'down'; }

    setState(next);
  }

  useEffect(() => {
    checkAll();
    const id = setInterval(checkAll, 15000);
    return () => clearInterval(id);
  }, []);

  return (
    <div className="flex flex-wrap gap-2">
      <Pill label="Auth" info={state.auth} />
      <Pill label="Todo" info={state.todo} />
      <Pill label="Report" info={state.report} />
      <Pill label="Admin" info={state.admin} />
    </div>
  );
}

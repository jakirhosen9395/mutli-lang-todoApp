import { useEffect, useMemo, useState } from 'react';
import { serviceClients } from '../lib/api';
import { useAuth } from '../store/auth';
import StatCard from '../components/StatCard';
import { Users, BadgeCheck, Hourglass, CalendarRange, Compass } from 'lucide-react';
import { LineChart, Line, ResponsiveContainer, Tooltip, CartesianGrid, XAxis, YAxis } from 'recharts';

export default function Admin() {
  const { getTokens, setTokens, logout, role } = useAuth();
  const { admin } = useMemo(() => serviceClients(getTokens, setTokens, logout), [getTokens, setTokens, logout]);

  const [summary, setSummary] = useState(null);
  const [users, setUsers] = useState({ items: [], total: 0 });
  const [events, setEvents] = useState({ items: [], total: 0 });
  const [q, setQ] = useState('');

  useEffect(() => {
    async function load() {
      const s = await admin.get('/api/admin/summary');
      setSummary(s.data);
      const u = await admin.get('/api/admin/users', { params: { page: 1, size: 10, q } });
      setUsers(u.data);
      const ev = await admin.get('/api/admin/events', { params: { page: 1, size: 10 } });
      setEvents(ev.data);
    }
    load();
    // eslint-disable-next-line
  }, [q]);

  if (role !== 'admin') {
    return <div className="max-w-7xl mx-auto p-4">You need admin role.</div>;
  }

  if (!summary) return <div className="max-w-7xl mx-auto p-4">Loading...</div>;

  const last7d = (summary.last7d || []).map(d => ({ date: d._id, count: d.count }));

  return (
    <div className="max-w-7xl mx-auto p-4 space-y-4">
      <div className="grid md:grid-cols-4 gap-4">
        <StatCard title="Users" value={summary.users} icon={Users} />
        <StatCard title="Todos Done" value={summary.todos?.done} icon={BadgeCheck} accent="green" />
        <StatCard title="Todos Pending" value={summary.todos?.pending} icon={Hourglass} accent="amber" />
        <StatCard title="Last 7 days" value={`${last7d.reduce((a,b)=>a+b.count,0)}`} icon={CalendarRange} />
      </div>

      <div className="card p-4 h-[340px]">
        <div className="flex items-center gap-2 font-semibold mb-2"><Compass className="h-5 w-5 text-brand-600" /> New todos (last 7d)</div>
        <ResponsiveContainer width="100%" height="100%">
          <LineChart data={last7d}>
            <CartesianGrid strokeDasharray="3 3" />
            <XAxis dataKey="date" /><YAxis /><Tooltip />
            <Line type="monotone" dataKey="count" stroke="#0ea5e9" />
          </LineChart>
        </ResponsiveContainer>
      </div>

      <div className="grid md:grid-cols-2 gap-4">
        <div className="card p-4">
          <div className="flex items-center justify-between mb-2">
            <div className="font-semibold">Users</div>
            <input className="input w-48" placeholder="search email..." value={q} onChange={e=>setQ(e.target.value)} />
          </div>
          <div className="overflow-auto">
            <table className="min-w-full text-sm">
              <thead className="bg-slate-50">
                <tr>
                  <th className="text-left p-2">Email</th>
                  <th className="text-left p-2">Role</th>
                  <th className="text-left p-2">Created</th>
                </tr>
              </thead>
              <tbody>
                {(users.items || []).map(u => (
                  <tr key={u._id} className="border-b">
                    <td className="p-2">{u.email}</td>
                    <td className="p-2">{u.role}</td>
                    <td className="p-2">{u.created_at ? new Date(u.created_at).toLocaleString() : '-'}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>

        <div className="card p-4">
          <div className="font-semibold mb-2">Recent events</div>
          <div className="space-y-2 max-h-[300px] overflow-auto">
            {(events.items || []).map((ev, i) => (
              <div key={i} className="flex items-center justify-between text-sm border-b pb-1">
                <div>
                  <div className="font-medium">{ev.type}</div>
                  <div className="text-slate-500">{ev.metadata ? JSON.stringify(ev.metadata) : '-'}</div>
                </div>
                <div className="text-slate-500">{ev.ts ? new Date(ev.ts).toLocaleString() : ''}</div>
              </div>
            ))}
          </div>
        </div>
      </div>
    </div>
  );
}

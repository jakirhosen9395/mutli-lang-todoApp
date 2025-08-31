import { useEffect, useMemo, useState } from 'react';
import { serviceClients } from '../lib/api';
import { useAuth } from '../store/auth';
import { PieChart, Pie, Cell, ResponsiveContainer, Tooltip, LineChart, Line, XAxis, YAxis, CartesianGrid } from 'recharts';
import StatCard from '../components/StatCard';
import { CheckCircle2, Clock, ActivitySquare } from 'lucide-react';

export default function Reports() {
  const { getTokens, setTokens, logout } = useAuth();
  const { report } = useMemo(() => serviceClients(getTokens, setTokens, logout), [getTokens, setTokens, logout]);

  const [data, setData] = useState(null);
  const [since, setSince] = useState('30d');
  const COLORS = ['#22c55e', '#ef4444'];

  async function load() {
    const r = await report.get('/api/report/me', { params: { since } });
    setData(r.data);
  }

  useEffect(() => { load(); /* eslint-disable-next-line */ }, [since]);

  if (!data) return <div className="max-w-7xl mx-auto p-4">Loading...</div>;

  const pieData = [
    { name: 'Completed', value: data.completed },
    { name: 'Pending', value: data.pending }
  ];
  const daily = (data.daily || []).map(d => ({ date: d.date, count: d.count, completed: d.completed }));

  return (
    <div className="max-w-7xl mx-auto p-4 space-y-4">
      <div className="flex items-center gap-2">
        <select className="input w-40" value={since} onChange={e=>setSince(e.target.value)}>
          <option value="7d">last 7d</option>
          <option value="30d">last 30d</option>
          <option value="90d">last 90d</option>
        </select>
      </div>

      <div className="grid md:grid-cols-3 gap-4">
        <StatCard title="Total Todos" value={data.total_todos} icon={ActivitySquare} />
        <StatCard title="Completed" value={data.completed} icon={CheckCircle2} accent="green" />
        <StatCard title="Pending" value={data.pending} icon={Clock} accent="amber" />
      </div>

      <div className="grid md:grid-cols-2 gap-4">
        <div className="card p-4 h-[340px]">
          <div className="font-semibold mb-2">Completion split</div>
          <ResponsiveContainer width="100%" height="100%">
            <PieChart>
              <Pie data={pieData} dataKey="value" nameKey="name" cx="50%" cy="45%" outerRadius={95} label>
                {pieData.map((entry, index) => (<Cell key={`cell-${index}`} fill={COLORS[index % COLORS.length]} />))}
              </Pie>
              <Tooltip />
            </PieChart>
          </ResponsiveContainer>
        </div>

        <div className="card p-4 h-[340px]">
          <div className="font-semibold mb-2">Daily activity</div>
          <ResponsiveContainer width="100%" height="100%">
            <LineChart data={daily}>
              <CartesianGrid strokeDasharray="3 3" />
              <XAxis dataKey="date" />
              <YAxis />
              <Tooltip />
              <Line type="monotone" dataKey="count" stroke="#0ea5e9" />
              <Line type="monotone" dataKey="completed" stroke="#22c55e" />
            </LineChart>
          </ResponsiveContainer>
        </div>
      </div>
    </div>
  );
}

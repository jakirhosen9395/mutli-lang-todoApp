import { useEffect, useMemo, useState } from 'react';
import { serviceClients } from '../lib/api';
import { useAuth } from '../store/auth';
import { Plus, CheckSquare, Search, Trash2, CalendarDays, ListTodo } from 'lucide-react';
import dayjs from 'dayjs';

export default function Tasks() {
  const { getTokens, setTokens, logout } = useAuth();
  const { todo } = useMemo(() => serviceClients(getTokens, setTokens, logout), [getTokens, setTokens, logout]);

  const [items, setItems] = useState([]);
  const [q, setQ] = useState('');
  const [status, setStatus] = useState('');
  const [label, setLabel] = useState('');
  const [overdue, setOverdue] = useState(false);
  const [limit, setLimit] = useState(10);
  const [cursor, setCursor] = useState(null);

  const [title, setTitle] = useState('');
  const [labels, setLabels] = useState('');

  async function fetchList(nextCursor=null) {
    const params = { limit };
    if (q) params.q = q;
    if (status) params.status = status;
    if (label) params.label = label;
    if (overdue) params.overdue = true;
    if (nextCursor) params.cursor = nextCursor;

    const r = await todo.get('/api/todos', { params });
    setItems(r.data.items || []);
    setCursor(r.data.next_cursor || null);
  }

  useEffect(() => { fetchList(); /* eslint-disable-next-line */ }, []);

  return (
    <div className="max-w-7xl mx-auto p-4 space-y-4">
      {/* Filters */}
      <div className="card p-4">
        <div className="grid md:grid-cols-5 gap-3">
          <div className="col-span-2 flex items-center gap-2">
            <Search className="h-5 w-5 text-slate-400" />
            <input className="input" placeholder="search text..." value={q} onChange={e=>setQ(e.target.value)} />
          </div>
          <select className="input" value={status} onChange={e=>setStatus(e.target.value)}>
            <option value="">status: any</option>
            <option value="todo">todo</option>
            <option value="in_progress">in_progress</option>
            <option value="blocked">blocked</option>
            <option value="done">done</option>
          </select>
          <input className="input" placeholder="label (e.g. e2e)" value={label} onChange={e=>setLabel(e.target.value)} />
          <label className="inline-flex items-center gap-2 text-sm">
            <input type="checkbox" checked={overdue} onChange={e=>setOverdue(e.target.checked)} />
            overdue only
          </label>
        </div>
        <div className="mt-3 flex gap-2">
          <button className="btn-outline" onClick={()=>fetchList()}>Apply</button>
          <button className="btn-outline" onClick={()=>fetchList(cursor)} disabled={!cursor}>Next page</button>
        </div>
      </div>

      {/* Create */}
      <div className="card p-4">
        <div className="flex items-center gap-2 mb-2">
          <Plus className="h-5 w-5 text-brand-600" />
          <h3 className="font-semibold">Add new task</h3>
        </div>
        <div className="grid md:grid-cols-4 gap-3">
          <input className="input col-span-2" placeholder="title" value={title} onChange={e=>setTitle(e.target.value)} />
          <input className="input" placeholder="labels (comma)" value={labels} onChange={e=>setLabels(e.target.value)} />
          <button className="btn-primary" onClick={async ()=>{
            if (!title.trim()) return;
            await todo.post('/api/todos', { title, labels: labels.split(',').map(s=>s.trim()).filter(Boolean), checklist: [{text:'first item'}] });
            setTitle(''); setLabels('');
            fetchList();
          }}>Create</button>
        </div>
      </div>

      {/* List */}
      <div className="grid md:grid-cols-2 lg:grid-cols-3 gap-4">
        {items.map(t => (
          <div key={t.id} className="card p-4 space-y-2">
            <div className="flex items-center justify-between">
              <div className="font-semibold">{t.title}</div>
              <div className="text-xs text-slate-500">{t.priority}</div>
            </div>
            {t.description && <div className="text-sm text-slate-600">{t.description}</div>}
            <div className="flex items-center justify-between text-xs text-slate-500">
              <div className="flex items-center gap-2">
                <ListTodo className="h-4 w-4" /> {t.checklist?.length || 0} items
              </div>
              <div className="flex items-center gap-2">
                <CalendarDays className="h-4 w-4" /> {t.due_at ? dayjs(t.due_at).format('MMM D') : 'no due'}
              </div>
            </div>
            <div className="flex flex-wrap gap-1">
              {(t.labels || []).map(lb => <span key={lb} className="tag">{lb}</span>)}
            </div>

            {/* Checklist */}
            <div className="space-y-1">
              {(t.checklist||[]).map(it => (
                <div key={it.id} className="flex items-center justify-between text-sm">
                  <label className="inline-flex items-center gap-2">
                    <input type="checkbox" checked={!!it.done}
                      onChange={async (e)=>{
                        await todo.patch(`/api/todos/${t.id}/checklist/${it.id}`, { done: e.target.checked });
                        fetchList();
                      }}/>
                    <span className={it.done ? 'line-through text-slate-500' : ''}>{it.text}</span>
                  </label>
                  <button className="text-red-600" onClick={async()=>{
                    await todo.delete(`/api/todos/${t.id}/checklist/${it.id}`);
                    fetchList();
                  }}><Trash2 className="h-4 w-4" /></button>
                </div>
              ))}
            </div>

            <div className="flex items-center gap-2 pt-2">
              <button className="btn-outline" onClick={async()=>{
                await todo.patch(`/api/todos/${t.id}`, { completed: true });
                fetchList();
              }}><CheckSquare className="h-4 w-4 mr-1" /> Complete</button>
              <button className="btn-outline" onClick={async()=>{
                await todo.delete(`/api/todos/${t.id}`);
                fetchList();
              }}><Trash2 className="h-4 w-4 mr-1" /> Delete</button>
            </div>
          </div>
        ))}
      </div>
    </div>
  );
}

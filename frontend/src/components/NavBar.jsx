import { Link, useLocation, useNavigate } from 'react-router-dom';
import { useAuth } from '../store/auth';
import HealthPills from './HealthPills';
import { LayoutDashboard, ListChecks, LineChart, Shield, LogOut } from 'lucide-react';

export default function NavBar() {
  const { user, role, logout } = useAuth();
  const nav = useNavigate();
  const loc = useLocation();

  const tabs = [
    { to: '/tasks', label: 'Tasks', icon: ListChecks },
    { to: '/reports', label: 'Reports', icon: LineChart },
  ];
  if (role === 'admin') tabs.push({ to: '/admin', label: 'Admin', icon: Shield });

  return (
    <header className="sticky top-0 z-20 bg-white/70 backdrop-blur border-b border-slate-200">
      <div className="max-w-7xl mx-auto px-4 py-3 flex items-center gap-4">
        <div className="flex items-center gap-2 font-bold text-brand-700">
          <LayoutDashboard className="h-6 w-6" />
          <span>A1 Dashboard</span>
        </div>

        <nav className="flex-1">
          <ul className="flex items-center gap-4">
            {tabs.map(t => {
              const Icon = t.icon;
              const active = loc.pathname.startsWith(t.to);
              return (
                <li key={t.to}>
                  <Link
                    to={t.to}
                    className={`inline-flex items-center gap-1 px-3 py-1.5 rounded-md ${active ? 'bg-brand-600 text-white' : 'text-slate-700 hover:bg-brand-50'}`}
                  >
                    <Icon className="h-4 w-4" /> {t.label}
                  </Link>
                </li>
              );
            })}
          </ul>
        </nav>

        <div className="hidden md:block">
          <HealthPills />
        </div>

        <div className="flex items-center gap-3">
          {user && <span className="text-sm text-slate-600">{user.email} <span className="tag ml-1">{user.role}</span></span>}
          {user && (
            <button className="btn-outline" onClick={async () => { await logout(); nav('/login'); }}>
              <LogOut className="h-4 w-4 mr-1" /> Logout
            </button>
          )}
        </div>
      </div>
    </header>
  );
}

import { clsx } from 'clsx';

export default function StatCard({ title, value, icon: Icon, accent='brand' }) {
  return (
    <div className="card p-4 flex items-center gap-3">
      <div className={clsx('rounded-lg p-2', `bg-${accent}-100 text-${accent}-700`)}>
        {Icon && <Icon className="h-6 w-6" />}
      </div>
      <div>
        <div className="text-sm text-slate-600">{title}</div>
        <div className="text-2xl font-semibold">{value}</div>
      </div>
    </div>
  );
}

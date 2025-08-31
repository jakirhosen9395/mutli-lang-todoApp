import { Link } from 'react-router-dom';

export default function NotFound() {
  return (
    <div className="min-h-[60vh] flex flex-col items-center justify-center">
      <div className="text-6xl font-black text-brand-600">404</div>
      <p className="text-slate-600 mt-2">Page not found</p>
      <Link className="btn-primary mt-4" to="/tasks">Go to Tasks</Link>
    </div>
  );
}

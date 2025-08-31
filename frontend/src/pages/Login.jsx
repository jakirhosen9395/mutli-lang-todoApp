import { useState } from 'react';
import { useAuth } from '../store/auth';
import { ShieldCheck } from 'lucide-react';
import { Link, useNavigate } from 'react-router-dom';
import HealthPills from '../components/HealthPills';

export default function Login() {
  const { login, loading } = useAuth();
  const [email, setEmail] = useState('user1@example.com');
  const [password, setPassword] = useState('password123');
  const [err, setErr] = useState(null);
  const nav = useNavigate();

  async function onSubmit(e) {
    e.preventDefault();
    setErr(null);
    try {
      await login(email, password);
      nav('/tasks');
    } catch (e2) {
      setErr('Login failed');
    }
  }

  return (
    <div className="min-h-screen flex items-center justify-center px-4">
      <div className="w-full max-w-md card p-6">
        <div className="flex items-center gap-2 mb-4">
          <ShieldCheck className="h-6 w-6 text-brand-600" />
          <h1 className="text-xl font-semibold">Sign in</h1>
        </div>

        <form onSubmit={onSubmit} className="space-y-3">
          <input className="input" type="email" placeholder="email" value={email} onChange={e=>setEmail(e.target.value)} required />
          <input className="input" type="password" placeholder="password" value={password} onChange={e=>setPassword(e.target.value)} required />
          {err && <div className="text-red-600 text-sm">{err}</div>}
          <button className="w-full btn-primary" disabled={loading}>{loading ? '...' : 'Login'}</button>
        </form>

        <div className="text-sm mt-3">
          No account? <Link className="text-brand-700 underline" to="/register">Register</Link>
        </div>

        <div className="mt-4">
          <HealthPills />
        </div>
      </div>
    </div>
  );
}

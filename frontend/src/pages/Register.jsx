import { useState } from 'react';
import { useAuth } from '../store/auth';
import { UserPlus } from 'lucide-react';
import { Link, useNavigate } from 'react-router-dom';

export default function Register() {
  const { register, loading } = useAuth();
  const [email, setEmail] = useState('user2@example.com');
  const [password, setPassword] = useState('password123');
  const [role, setRole] = useState('user');
  const nav = useNavigate();

  async function onSubmit(e) {
    e.preventDefault();
    await register(email, password, role);
    nav('/tasks');
  }

  return (
    <div className="min-h-screen flex items-center justify-center px-4">
      <div className="w-full max-w-md card p-6">
        <div className="flex items-center gap-2 mb-4">
          <UserPlus className="h-6 w-6 text-brand-600" />
          <h1 className="text-xl font-semibold">Register</h1>
        </div>
        <form onSubmit={onSubmit} className="space-y-3">
          <input className="input" type="email" placeholder="email" value={email} onChange={e=>setEmail(e.target.value)} required />
          <input className="input" type="password" placeholder="password (min 6)" value={password} onChange={e=>setPassword(e.target.value)} required />
          <select className="input" value={role} onChange={e=>setRole(e.target.value)}>
            <option value="user">user</option>
            <option value="admin">admin</option>
          </select>
          <button className="w-full btn-primary" disabled={loading}>{loading ? '...' : 'Create account'}</button>
        </form>
        <div className="text-sm mt-3">
          Already have an account? <Link className="text-brand-700 underline" to="/login">Login</Link>
        </div>
      </div>
    </div>
  );
}

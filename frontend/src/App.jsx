import { BrowserRouter, Routes, Route, Navigate } from 'react-router-dom';
import { useEffect } from 'react';
import { useAuth } from './store/auth';
import NavBar from './components/NavBar';
import Login from './pages/Login';
import Register from './pages/Register';
import Tasks from './pages/Tasks';
import Reports from './pages/Reports';
import Admin from './pages/Admin';
import NotFound from './pages/NotFound';
import './styles.css';

function Protected({ children }) {
  const { accessToken, me } = useAuth();
  useEffect(()=>{ me().catch(()=>{}); /* eslint-disable-next-line */ },[]);
  if (!accessToken) return <Navigate to="/login" replace />;
  return (<>{children}</>);
}

export default function App() {
  return (
    <BrowserRouter>
      <NavBar />
      <main>
        <Routes>
          <Route path="/" element={<Navigate to="/tasks" />} />
          <Route path="/login" element={<Login/>} />
          <Route path="/register" element={<Register/>} />
          <Route path="/tasks" element={<Protected><Tasks/></Protected>} />
          <Route path="/reports" element={<Protected><Reports/></Protected>} />
          <Route path="/admin" element={<Protected><Admin/></Protected>} />
          <Route path="*" element={<NotFound/>} />
        </Routes>
      </main>
    </BrowserRouter>
  );
}

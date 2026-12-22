import { ArrowRight, LockKeyhole } from 'lucide-react'
import { FormEvent, useState } from 'react'
import { Link, useLocation, useNavigate } from 'react-router-dom'
import { useAuth } from '../context/AuthContext'
import { useToast } from '../context/ToastContext'
import { extractApiError } from '../api/services'

export function LoginPage() {
  const { login } = useAuth(); const { push } = useToast(); const navigate = useNavigate(); const location = useLocation()
  const [email, setEmail] = useState(''); const [password, setPassword] = useState(''); const [loading, setLoading] = useState(false)
  const submit = async (event: FormEvent) => { event.preventDefault(); setLoading(true); try { const user = await login(email, password); push(`Welcome back, ${user.name.split(' ')[0]}`, 'success'); navigate((location.state as { from?: string })?.from || '/catalog') } catch (error) { push(extractApiError(error, 'Unable to sign in'), 'error') } finally { setLoading(false) } }
  return <div className="mx-auto grid max-w-4xl overflow-hidden rounded-3xl border border-line bg-white shadow-soft md:grid-cols-2"><div className="bg-navy p-8 text-white md:p-12"><LockKeyhole size={27} className="text-[#f6b5a5]" /><h1 className="mt-12 text-4xl font-black tracking-tight">Welcome back to northstar.</h1><p className="mt-5 text-sm leading-7 text-white/70">Sign in to view live orders, delivery tracking, and your saved checkout context.</p></div><form onSubmit={submit} className="p-7 md:p-12"><p className="text-xs font-bold uppercase tracking-[0.16em] text-coral">Customer account</p><h2 className="mt-3 text-2xl font-black text-ink">Sign in</h2><div className="mt-8 space-y-5"><label className="block"><span className="label">Email</span><input required type="email" className="input" value={email} onChange={(event) => setEmail(event.target.value)} /></label><label className="block"><span className="label">Password</span><input required minLength={8} type="password" className="input" value={password} onChange={(event) => setPassword(event.target.value)} /></label></div><button disabled={loading} className="btn-primary mt-7 w-full">{loading ? 'Signing in…' : 'Sign in'} <ArrowRight size={17} /></button><p className="mt-6 text-center text-sm text-slate">New here? <Link to="/register" className="font-bold text-navy hover:text-coral">Create an account</Link></p></form></div>
}

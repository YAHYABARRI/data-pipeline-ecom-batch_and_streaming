import { Link, NavLink, Outlet, useNavigate } from 'react-router-dom'
import { LogOut, Menu, Package, ShoppingBag, X } from 'lucide-react'
import { useState } from 'react'
import { useAuth } from '../context/AuthContext'
import { useCart } from '../context/CartContext'

const navClass = ({ isActive }: { isActive: boolean }) => `flex items-center gap-3 rounded-xl px-3 py-2.5 text-sm font-semibold transition ${isActive ? 'bg-navy text-white' : 'text-slate hover:bg-cloud hover:text-ink'}`

function Brand() { return <Link to="/" className="flex items-center gap-2.5"><span className="grid h-9 w-9 place-items-center rounded-xl bg-coral text-white"><Package size={19} /></span><span className="text-lg font-black tracking-tight text-navy">northstar<span className="text-coral">.</span></span></Link> }

export function Layout() {
  const { user, logout } = useAuth()
  const { count } = useCart()
  const navigate = useNavigate()
  const [open, setOpen] = useState(false)
  const close = () => setOpen(false)
  const signOut = () => { logout(); navigate('/') }

  return <div className="min-h-screen bg-cloud">
    <header className="sticky top-0 z-40 border-b border-line bg-white/95 backdrop-blur">
      <div className="mx-auto flex h-16 max-w-[1440px] items-center justify-between px-4 md:px-8">
        <div className="flex items-center gap-4"><button className="rounded-lg p-2 text-slate md:hidden" onClick={() => setOpen(!open)} aria-label="Open menu">{open ? <X /> : <Menu />}</button><Brand /></div>
        <div className="hidden items-center gap-7 md:flex"><NavLink to="/catalog" className="text-sm font-semibold text-slate hover:text-navy">Shop</NavLink>{user && <><NavLink to="/orders" className="text-sm font-semibold text-slate hover:text-navy">My orders</NavLink><NavLink to="/returns" className="text-sm font-semibold text-slate hover:text-navy">Returns</NavLink></>}</div>
        <div className="flex items-center gap-2">
          {user ? <button onClick={signOut} className="hidden rounded-xl p-2.5 text-slate hover:bg-cloud hover:text-coral sm:block" aria-label="Log out"><LogOut size={19} /></button> : <Link to="/login" className="hidden text-sm font-bold text-navy sm:block">Sign in</Link>}
          <Link to="/cart" className="relative rounded-xl p-2.5 text-slate hover:bg-cloud hover:text-navy" aria-label="Shopping bag"><ShoppingBag size={20} />{count > 0 && <span className="absolute -right-0.5 -top-0.5 grid h-5 min-w-5 place-items-center rounded-full bg-coral px-1 text-[10px] font-bold text-white">{count}</span>}</Link>
        </div>
      </div>
    </header>
    {open && <div className="fixed inset-0 z-30 bg-ink/20 md:hidden" onClick={close}><aside className="h-full w-72 bg-white p-5" onClick={(event) => event.stopPropagation()}><Brand /><div className="mt-8 flex flex-col gap-2"><NavLink onClick={close} to="/catalog" className={navClass}>Shop</NavLink>{user && <><NavLink onClick={close} to="/orders" className={navClass}>My orders</NavLink><NavLink onClick={close} to="/returns" className={navClass}>Returns</NavLink></>}{user ? <button onClick={signOut} className={navClass({ isActive: false })}><LogOut size={17} />Log out</button> : <NavLink onClick={close} to="/login" className={navClass}>Sign in</NavLink>}</div></aside></div>}
    <main className="mx-auto max-w-[1440px] px-4 py-7 md:px-8 md:py-10"><Outlet /></main>
    <footer className="mt-12 border-t border-line bg-white"><div className="mx-auto flex max-w-[1440px] flex-col gap-3 px-4 py-7 text-sm text-slate md:flex-row md:items-center md:justify-between md:px-8"><p><span className="font-bold text-navy">northstar.</span> Thoughtful delivery from cart to doorstep.</p><p>Operational data powered by the Delivery Lakehouse.</p></div></footer>
  </div>
}

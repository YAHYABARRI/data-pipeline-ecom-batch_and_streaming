import { createContext, useCallback, useContext, useMemo, useState, type ReactNode } from 'react'
import { CheckCircle2, CircleAlert, X } from 'lucide-react'

type ToastKind = 'success' | 'error' | 'info'
interface Toast { id: number; message: string; kind: ToastKind }
interface ToastContextValue { show: (message: string, kind?: ToastKind) => void; push: (message: string, kind?: ToastKind) => void }
const ToastContext = createContext<ToastContextValue | undefined>(undefined)

export function ToastProvider({ children }: { children: ReactNode }) {
  const [toasts, setToasts] = useState<Toast[]>([])
  const show = useCallback((message: string, kind: ToastKind = 'info') => {
    const id = Date.now() + Math.random()
    setToasts((current) => [...current, { id, message, kind }])
    window.setTimeout(() => setToasts((current) => current.filter((toast) => toast.id !== id)), 4200)
  }, [])
  const value = useMemo(() => ({ show, push: show }), [show])
  return <ToastContext.Provider value={value}>
    {children}
    <div className="fixed right-4 top-20 z-50 flex w-[min(360px,calc(100vw-2rem))] flex-col gap-3" aria-live="polite">
      {toasts.map((toast) => <div key={toast.id} className="flex items-start gap-3 rounded-2xl border border-line bg-white p-4 shadow-soft">
        {toast.kind === 'success' ? <CheckCircle2 className="mt-0.5 text-mint" size={19} /> : <CircleAlert className={toast.kind === 'error' ? 'mt-0.5 text-coral' : 'mt-0.5 text-navy'} size={19} />}
        <p className="flex-1 text-sm font-medium text-ink">{toast.message}</p>
        <button onClick={() => setToasts((current) => current.filter((item) => item.id !== toast.id))} aria-label="Dismiss notification"><X size={16} /></button>
      </div>)}
    </div>
  </ToastContext.Provider>
}

export function useToast() {
  const context = useContext(ToastContext)
  if (!context) throw new Error('useToast must be used inside ToastProvider')
  return context
}

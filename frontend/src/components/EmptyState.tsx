import { PackageOpen } from 'lucide-react'
import type { ReactNode } from 'react'

export function EmptyState({ title, description, action }: { title: string; description: string; action?: ReactNode }) {
  return <div className="card flex flex-col items-center justify-center px-6 py-16 text-center"><span className="grid h-14 w-14 place-items-center rounded-2xl bg-cloud text-slate"><PackageOpen size={26} /></span><h2 className="mt-5 text-xl font-bold text-ink">{title}</h2><p className="mt-2 max-w-md text-sm leading-6 text-slate">{description}</p>{action && <div className="mt-6">{action}</div>}</div>
}

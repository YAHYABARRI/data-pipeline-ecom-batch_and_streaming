import type { ReactNode } from 'react'

export function PageHeader({ eyebrow, title, description, action }: { eyebrow?: string; title: string; description?: string; action?: ReactNode }) {
  return <div className="mb-8 flex flex-col gap-5 md:flex-row md:items-end md:justify-between"><div><p className="mb-2 text-xs font-bold uppercase tracking-[0.16em] text-coral">{eyebrow}</p><h1 className="section-title">{title}</h1>{description && <p className="mt-3 max-w-2xl text-sm leading-6 text-slate">{description}</p>}</div>{action}</div>
}

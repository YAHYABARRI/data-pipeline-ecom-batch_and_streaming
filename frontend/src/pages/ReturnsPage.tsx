import { RotateCcw } from 'lucide-react'
import { useQuery } from '@tanstack/react-query'
import { returnApi } from '../api/services'
import { EmptyState } from '../components/EmptyState'
import { LoadingGrid } from '../components/LoadingGrid'
import { PageHeader } from '../components/PageHeader'
import { StatusBadge } from '../components/StatusBadge'
import { formatDate, returnStatusLabel } from '../lib/utils'

export function ReturnsPage() {
  const returns = useQuery({ queryKey: ['returns'], queryFn: async () => (await returnApi.list()).data })
  return <div><PageHeader eyebrow="Account" title="Your returns" description="Review return requests submitted from your order details." />{returns.isLoading ? <LoadingGrid count={2} /> : returns.isError ? <EmptyState title="Returns unavailable" description="We could not load your return requests." /> : !returns.data?.length ? <EmptyState title="No return requests" description="If an order is not right, open its details and submit a return reason." /> : <div className="space-y-3">{returns.data.map((item) => <div className="card flex flex-col gap-4 p-5 md:flex-row md:items-center md:justify-between" key={item.return_id}><div className="flex gap-3"><span className="grid h-10 w-10 shrink-0 place-items-center rounded-xl bg-coral/10 text-coral"><RotateCcw size={18} /></span><div><p className="font-bold text-ink">Order {item.order_id.slice(0, 8)}</p><p className="mt-1 text-sm text-slate">{item.return_reason} · Requested {formatDate(item.request_timestamp)}</p></div></div><StatusBadge status={item.return_status} label={returnStatusLabel(item.return_status)} /></div>)}</div>}</div>
}

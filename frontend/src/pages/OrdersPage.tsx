import { ArrowRight, ClipboardList } from 'lucide-react'
import { Link } from 'react-router-dom'
import { useQuery } from '@tanstack/react-query'
import { orderApi } from '../api/services'
import { EmptyState } from '../components/EmptyState'
import { LoadingGrid } from '../components/LoadingGrid'
import { PageHeader } from '../components/PageHeader'
import { StatusBadge } from '../components/StatusBadge'
import { formatCurrency, formatDate, orderStatusLabel } from '../lib/utils'

export function OrdersPage() {
  const orders = useQuery({ queryKey: ['orders'], queryFn: async () => (await orderApi.list()).data })
  return <div><PageHeader eyebrow="Account" title="Your orders" description="Follow order status and delivery milestones from the operational system." />{orders.isLoading ? <LoadingGrid count={3} /> : orders.isError ? <EmptyState title="Orders unavailable" description="We could not load your orders. Please try again when the API is available." /> : !orders.data?.length ? <EmptyState title="No orders yet" description="Your completed checkout activity will appear here." action={<Link to="/catalog" className="btn-primary">Start shopping</Link>} /> : <div className="space-y-4">{orders.data.map((order) => <Link to={`/orders/${order.order_id}`} key={order.order_id} className="card block p-5 transition hover:-translate-y-0.5 hover:border-navy md:p-6"><div className="flex flex-col gap-4 md:flex-row md:items-center md:justify-between"><div><div className="flex items-center gap-3"><ClipboardList size={18} className="text-coral" /><p className="font-black text-navy">{order.order_reference}</p><StatusBadge status={order.status} label={orderStatusLabel(order.status)} /></div><p className="mt-2 text-sm text-slate">Placed {formatDate(order.order_date)} · {order.items.length} line item{order.items.length === 1 ? '' : 's'}</p></div><div className="flex items-center justify-between gap-6 md:justify-end"><p className="text-lg font-black text-ink">{formatCurrency(order.total_amount, order.currency)}</p><ArrowRight size={18} className="text-slate" /></div></div></Link>)}</div>}</div>
}

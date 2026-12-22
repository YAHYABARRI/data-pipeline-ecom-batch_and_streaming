import { ArrowLeft, Minus, Plus, ShoppingBag } from 'lucide-react'
import { Link, useParams } from 'react-router-dom'
import { useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { catalogApi } from '../api/services'
import { useCart } from '../context/CartContext'
import { useToast } from '../context/ToastContext'
import { imageForProduct, formatCurrency } from '../lib/utils'
import { EmptyState } from '../components/EmptyState'

export function ProductDetailPage() {
  const { productId = '' } = useParams()
  const product = useQuery({ queryKey: ['product', productId], queryFn: async () => (await catalogApi.product(productId)).data, enabled: Boolean(productId) })
  const { add } = useCart(); const { push } = useToast(); const [quantity, setQuantity] = useState(1)
  if (product.isLoading) return <div className="card h-96 animate-pulse" />
  if (product.isError || !product.data) return <EmptyState title="Product not found" description="This product is unavailable or the catalog service could not be reached." action={<Link to="/catalog" className="btn-primary">Back to shop</Link>} />
  const item = product.data
  return <div><Link to="/catalog" className="mb-7 inline-flex items-center gap-2 text-sm font-bold text-slate hover:text-navy"><ArrowLeft size={16} /> Back to shop</Link><div className="grid gap-8 md:grid-cols-2"><div className="overflow-hidden rounded-3xl border border-line bg-white"><img src={imageForProduct(item)} alt="" className="h-full min-h-80 w-full object-cover" /></div><div className="flex flex-col justify-center"><p className="text-xs font-bold uppercase tracking-[0.16em] text-coral">{item.category_name || 'Collection'} · {item.sku}</p><h1 className="mt-3 text-4xl font-black tracking-tight text-ink">{item.name}</h1><p className="mt-4 text-2xl font-bold text-navy">{formatCurrency(item.price)}</p><p className="mt-6 max-w-xl leading-7 text-slate">{item.description || 'A considered addition to your everyday routine, selected from the live product catalog.'}</p><p className="mt-5 text-sm font-semibold text-mint">{item.stock_quantity > 0 ? `${item.stock_quantity} available now` : 'Currently out of stock'}</p><div className="mt-8 flex flex-wrap items-center gap-3"><div className="flex items-center rounded-xl border border-line bg-white"><button className="p-3 text-slate" onClick={() => setQuantity(Math.max(1, quantity - 1))} aria-label="Decrease quantity"><Minus size={16} /></button><span className="w-9 text-center text-sm font-bold">{quantity}</span><button className="p-3 text-slate" onClick={() => setQuantity(Math.min(item.stock_quantity, quantity + 1))} aria-label="Increase quantity"><Plus size={16} /></button></div><button className="btn-primary" disabled={item.stock_quantity === 0} onClick={() => { add(item, quantity); push('Added to cart', 'success') }}><ShoppingBag size={17} /> Add to cart</button></div></div></div></div>
}

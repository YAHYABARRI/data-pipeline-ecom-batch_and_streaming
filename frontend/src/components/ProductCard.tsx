import { Link } from 'react-router-dom'
import { ShoppingBag, Plus } from 'lucide-react'
import type { Product } from '../types'
import { useCart } from '../context/CartContext'
import { useToast } from '../context/ToastContext'
import { formatCurrency, imageForProduct } from '../lib/utils'

export function ProductCard({ product }: { product: Product }) {
  const { add } = useCart()
  const { show } = useToast()
  const outOfStock = product.stock_quantity <= 0
  const addProduct = () => {
    add(product)
    show(`${product.name} added to your bag`, 'success')
  }
  return <article className="group overflow-hidden rounded-2xl border border-line bg-white shadow-soft transition hover:-translate-y-0.5">
    <Link to={`/products/${product.product_id}`} className="block overflow-hidden bg-cloud">
      <img src={imageForProduct(product)} alt={product.name} className="aspect-[4/3] w-full object-cover transition duration-300 group-hover:scale-[1.02]" />
    </Link>
    <div className="p-4">
      <div className="mb-2 flex items-center justify-between gap-2">
        <p className="text-[11px] font-bold uppercase tracking-[0.12em] text-slate">{product.category_name || 'Collection'}</p>
        {product.stock_quantity > 0 && product.stock_quantity < 10 && <span className="text-[11px] font-bold text-coral">Low stock</span>}
      </div>
      <Link to={`/products/${product.product_id}`} className="line-clamp-1 text-base font-bold text-ink hover:text-navy">{product.name}</Link>
      <div className="mt-4 flex items-center justify-between gap-3">
        <span className="text-lg font-bold text-ink">{formatCurrency(product.price)}</span>
        <button className="btn-primary px-3 py-2" onClick={addProduct} disabled={outOfStock} aria-label={`Add ${product.name} to cart`}>
          {outOfStock ? 'Sold out' : <><Plus size={16} /><span className="hidden sm:inline">Add</span><ShoppingBag size={16} className="sm:hidden" /></>}
        </button>
      </div>
    </div>
  </article>
}

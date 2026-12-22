import { Search, SlidersHorizontal, Sparkles } from 'lucide-react'
import { useMemo, useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { catalogApi } from '../api/services'
import { ProductCard } from '../components/ProductCard'
import { LoadingGrid } from '../components/LoadingGrid'
import { EmptyState } from '../components/EmptyState'
import { PageHeader } from '../components/PageHeader'

export function CatalogPage({ featured = false }: { featured?: boolean }) {
  const [search, setSearch] = useState('')
  const [category, setCategory] = useState('')
  const categories = useQuery({ queryKey: ['categories'], queryFn: async () => (await catalogApi.categories()).data })
  const products = useQuery({
    queryKey: ['products', { search, category }],
    queryFn: async () => (await catalogApi.products({ page: 1, page_size: featured ? 6 : 24, search: search || undefined, category_id: category || undefined })).data,
  })
  const visible = useMemo(() => products.data?.items ?? [], [products.data])

  return <div>
    {featured && <section className="mb-12 grid overflow-hidden rounded-3xl bg-navy text-white md:grid-cols-[1.1fr_0.9fr]"><div className="px-6 py-12 md:px-12 md:py-16"><p className="mb-4 flex items-center gap-2 text-xs font-bold uppercase tracking-[0.16em] text-[#f6b5a5]"><Sparkles size={15} /> Everyday essentials, delivered</p><h1 className="max-w-xl text-4xl font-black leading-tight tracking-tight md:text-6xl">A calmer way to shop and follow every delivery.</h1><p className="mt-5 max-w-lg text-sm leading-7 text-white/70">Discover useful products, place a real order, and keep its journey visible from checkout to doorstep.</p><a href="#catalog" className="mt-8 inline-flex rounded-xl bg-coral px-5 py-3 text-sm font-bold text-white transition hover:bg-[#d95f49]">Explore the collection</a></div><div className="hidden min-h-[280px] bg-[url('/product-images/home.svg')] bg-cover bg-center md:block" /></section>}
    <div id="catalog"><PageHeader eyebrow={featured ? 'Curated collection' : 'Shop'} title={featured ? 'Find your next favorite.' : 'The collection'} description="Browse the live catalog supplied by the FastAPI service. Search and categories stay synchronized with the backend." /></div>
    <div className="mb-7 flex flex-col gap-3 rounded-2xl border border-line bg-white p-3 md:flex-row"><label className="relative flex-1"><Search className="absolute left-3 top-3 text-slate" size={18} /><input className="input pl-10" value={search} onChange={(event) => setSearch(event.target.value)} placeholder="Search products" /></label><label className="relative md:w-64"><SlidersHorizontal className="pointer-events-none absolute left-3 top-3 text-slate" size={17} /><select className="input appearance-none pl-10" value={category} onChange={(event) => setCategory(event.target.value)}><option value="">All categories</option>{categories.data?.map((item) => <option key={item.category_id} value={item.category_id}>{item.name}</option>)}</select></label></div>
    {products.isLoading ? <LoadingGrid count={featured ? 6 : 9} /> : products.isError ? <EmptyState title="Catalog unavailable" description="We could not load the live catalog. Check that the backend is running and try again." /> : visible.length === 0 ? <EmptyState title="No products found" description="Try a different search term or clear the category filter." /> : <div className="grid gap-5 sm:grid-cols-2 lg:grid-cols-3">{visible.map((product) => <ProductCard key={product.product_id} product={product} />)}</div>}
  </div>
}

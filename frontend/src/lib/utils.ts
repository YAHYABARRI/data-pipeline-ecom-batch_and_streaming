import type { DeliveryStatus, OrderStatus, Product, ReturnStatus } from '../types'

export const formatCurrency = (value: string | number, currency = 'USD') =>
  new Intl.NumberFormat('en-US', { style: 'currency', currency }).format(Number(value))

export const formatDate = (value: string | null | undefined, withTime = false) => {
  if (!value) return '—'
  return new Intl.DateTimeFormat('en-US', withTime
    ? { dateStyle: 'medium', timeStyle: 'short' }
    : { dateStyle: 'medium' }).format(new Date(value))
}

export const imageForProduct = (product: Product) => {
  const key = product.category_name?.toLowerCase() || ''
  if (key.includes('beauty')) return '/product-images/beauty.svg'
  if (key.includes('electronic')) return '/product-images/electronics.svg'
  if (key.includes('sport')) return '/product-images/sports.svg'
  if (key.includes('book')) return '/product-images/books.svg'
  return '/product-images/home.svg'
}

export const labelize = (value: string) => value.replaceAll('_', ' ').toLowerCase().replace(/\b\w/g, (letter) => letter.toUpperCase())
export const orderStatusLabel = (status: OrderStatus) => labelize(status)
export const deliveryStatusLabel = (status: DeliveryStatus) => labelize(status)
export const returnStatusLabel = (status: ReturnStatus) => labelize(status)

export const statusTone = (status: string) => {
  if (['DELIVERED', 'COMPLETED', 'APPROVED'].includes(status)) return 'bg-mint/10 text-mint'
  if (['FAILED', 'CANCELLED', 'REJECTED', 'RETURNED'].includes(status)) return 'bg-coral/10 text-coral'
  if (['SHIPPED', 'OUT_FOR_DELIVERY', 'PROCESSING'].includes(status)) return 'bg-blue-50 text-blue-700'
  return 'bg-amber-50 text-amber-700'
}


import { createContext, useContext, useMemo, useState, type ReactNode } from 'react'
import type { Product } from '../types'

export interface CartItem {
  product: Product
  quantity: number
}

interface CartContextValue {
  items: CartItem[]
  count: number
  subtotal: number
  add: (product: Product, quantity?: number) => void
  updateQuantity: (productId: string, quantity: number) => void
  remove: (productId: string) => void
  clear: () => void
}

const CartContext = createContext<CartContextValue | undefined>(undefined)
const CART_KEY = 'northstar_cart'

export function CartProvider({ children }: { children: ReactNode }) {
  const [items, setItems] = useState<CartItem[]>(() => {
    const saved = localStorage.getItem(CART_KEY)
    return saved ? JSON.parse(saved) as CartItem[] : []
  })

  const persist = (next: CartItem[]) => {
    setItems(next)
    localStorage.setItem(CART_KEY, JSON.stringify(next))
  }

  const value = useMemo<CartContextValue>(() => ({
    items,
    count: items.reduce((sum, item) => sum + item.quantity, 0),
    subtotal: items.reduce((sum, item) => sum + Number(item.product.price) * item.quantity, 0),
    add: (product, quantity = 1) => {
      const existing = items.find((item) => item.product.product_id === product.product_id)
      if (existing) {
        persist(items.map((item) => item.product.product_id === product.product_id
          ? { ...item, quantity: Math.min(item.quantity + quantity, product.stock_quantity) }
          : item))
      } else {
        persist([...items, { product, quantity: Math.min(quantity, product.stock_quantity) }])
      }
    },
    updateQuantity: (productId, quantity) => {
      if (quantity <= 0) {
        persist(items.filter((item) => item.product.product_id !== productId))
      } else {
        persist(items.map((item) => item.product.product_id === productId
          ? { ...item, quantity: Math.min(quantity, item.product.stock_quantity) }
          : item))
      }
    },
    remove: (productId) => persist(items.filter((item) => item.product.product_id !== productId)),
    clear: () => persist([]),
  }), [items])

  return <CartContext.Provider value={value}>{children}</CartContext.Provider>
}

export function useCart() {
  const context = useContext(CartContext)
  if (!context) throw new Error('useCart must be used inside CartProvider')
  return context
}

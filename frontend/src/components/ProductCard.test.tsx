import { render, screen } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { beforeEach, expect, test } from 'vitest'
import { MemoryRouter } from 'react-router-dom'
import { CartProvider, useCart } from '../context/CartContext'
import { ToastProvider } from '../context/ToastContext'
import { ProductCard } from './ProductCard'
import type { Product } from '../types'

const product: Product = {
  product_id: 'p-1', category_id: 'c-1', category_name: 'Home', sku: 'HOME-1', name: 'Everyday lamp', description: 'A warm lamp', price: '24.50', weight: '1.0', stock_quantity: 5, is_active: true,
}

function Count() { const { count } = useCart(); return <span data-testid="cart-count">{count}</span> }

beforeEach(() => localStorage.clear())

test('adds a live catalog product to the local cart', async () => {
  const user = userEvent.setup()
  render(<MemoryRouter><CartProvider><ToastProvider><ProductCard product={product} /><Count /></ToastProvider></CartProvider></MemoryRouter>)
  await user.click(screen.getByRole('button', { name: /add everyday lamp/i }))
  expect(screen.getByTestId('cart-count')).toHaveTextContent('1')
  expect(screen.getByText(/added to your bag/i)).toBeInTheDocument()
})

import { Navigate, Route, Routes } from 'react-router-dom'
import { Layout } from './components/Layout'
import { ProtectedRoute } from './components/ProtectedRoute'
import { CatalogPage } from './pages/CatalogPage'
import { ProductDetailPage } from './pages/ProductDetailPage'
import { CartPage } from './pages/CartPage'
import { CheckoutPage } from './pages/CheckoutPage'
import { LoginPage } from './pages/LoginPage'
import { RegisterPage } from './pages/RegisterPage'
import { OrdersPage } from './pages/OrdersPage'
import { OrderDetailPage } from './pages/OrderDetailPage'
import { ReturnsPage } from './pages/ReturnsPage'

export default function App() {
  return <Routes>
    <Route element={<Layout />}>
      <Route path="/" element={<CatalogPage featured />} />
      <Route path="/catalog" element={<CatalogPage />} />
      <Route path="/products/:productId" element={<ProductDetailPage />} />
      <Route path="/cart" element={<CartPage />} />
      <Route path="/login" element={<LoginPage />} />
      <Route path="/register" element={<RegisterPage />} />
      <Route element={<ProtectedRoute roles={['CUSTOMER', 'ADMIN']} />}>
        <Route path="/checkout" element={<CheckoutPage />} />
      </Route>
      <Route element={<ProtectedRoute roles={['CUSTOMER', 'ADMIN', 'MANAGER']} />}>
        <Route path="/orders" element={<OrdersPage />} />
        <Route path="/orders/:orderId" element={<OrderDetailPage />} />
        <Route path="/orders/:orderId/tracking" element={<OrderDetailPage />} />
        <Route path="/returns" element={<ReturnsPage />} />
      </Route>
      <Route path="*" element={<Navigate to="/" replace />} />
    </Route>
  </Routes>
}

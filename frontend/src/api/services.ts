import { apiClient } from './client'
import type {
  Category,
  Order,
  Product,
  ProductPage,
  ReturnRequest,
  TokenResponse,
  Tracking,
  User,
} from '../types'

export interface ProductFilters {
  page?: number
  page_size?: number
  category_id?: string
  search?: string
}

export interface RegisterPayload {
  name: string
  email: string
  password: string
  phone?: string
  city?: string
  address?: string
}

export interface OrderPayload {
  items: Array<{ product_id: string; quantity: number }>
  currency?: string
}

export const authApi = {
  register: (payload: RegisterPayload) => apiClient.post<User>('/auth/register', payload),
  login: (payload: { email: string; password: string }) => apiClient.post<TokenResponse>('/auth/login', payload),
  me: () => apiClient.get<User>('/auth/me'),
}

export const catalogApi = {
  categories: () => apiClient.get<Category[]>('/categories'),
  products: (filters: ProductFilters = {}) => apiClient.get<ProductPage>('/products', { params: filters }),
  product: (id: string) => apiClient.get<Product>(`/products/${id}`),
}

export const orderApi = {
  list: () => apiClient.get<Order[]>('/orders'),
  get: (id: string) => apiClient.get<Order>(`/orders/${id}`),
  create: (payload: OrderPayload, idempotencyKey: string) =>
    apiClient.post<Order>('/orders', payload, { headers: { 'Idempotency-Key': idempotencyKey } }),
  tracking: (id: string) => apiClient.get<Tracking>(`/orders/${id}/tracking`),
  requestReturn: (id: string, return_reason: string) =>
    apiClient.post<ReturnRequest>(`/orders/${id}/return`, { return_reason }),
}

export const returnApi = {
  list: () => apiClient.get<ReturnRequest[]>('/returns'),
}

export const extractApiError = (error: unknown, fallback = 'Something went wrong. Please try again.') => {
  if (typeof error === 'object' && error && 'response' in error) {
    const response = (error as { response?: { data?: { error?: { message?: string }; detail?: string } } }).response
    return response?.data?.error?.message || response?.data?.detail || fallback
  }
  return error instanceof Error ? error.message : fallback
}

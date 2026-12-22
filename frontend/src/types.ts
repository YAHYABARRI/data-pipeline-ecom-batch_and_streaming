export type Role = 'CUSTOMER' | 'ADMIN' | 'MANAGER'

export type OrderStatus =
  | 'CREATED'
  | 'PROCESSING'
  | 'SHIPPED'
  | 'OUT_FOR_DELIVERY'
  | 'DELIVERED'
  | 'CANCELLED'

export type DeliveryStatus =
  | 'PENDING'
  | 'ASSIGNED'
  | 'SHIPPED'
  | 'OUT_FOR_DELIVERY'
  | 'DELIVERED'
  | 'FAILED'
  | 'RETURNED'
  | 'CANCELLED'

export type ReturnStatus =
  | 'REQUESTED'
  | 'APPROVED'
  | 'COMPLETED'
  | 'REJECTED'
  | 'RECEIVED'
  | 'REFUNDED'
  | 'CANCELLED'

export interface User {
  customer_id: string
  name: string
  email: string
  phone: string | null
  city: string | null
  address: string | null
  role: Role
}

export interface TokenResponse {
  access_token: string
  token_type: string
  expires_in: number
  user: User
}

export interface Category {
  category_id: string
  name: string
  description: string | null
}

export interface Product {
  product_id: string
  category_id: string
  category_name: string | null
  sku: string
  name: string
  description: string | null
  price: string
  weight: string
  stock_quantity: number
  is_active: boolean
}

export interface ProductPage {
  items: Product[]
  page: number
  page_size: number
}

export interface OrderItem {
  order_item_id: string
  product_id: string
  quantity: number
  unit_price: string
}

export interface DeliverySummary {
  delivery_id: string
  status: DeliveryStatus
  carrier_id: string | null
  promised_delivery_date: string | null
  actual_delivery_date: string | null
  number_of_attempts: number
}

export interface Order {
  order_id: string
  order_reference: string
  customer_id: string
  order_date: string
  total_amount: string
  currency: string
  status: OrderStatus
  idempotency_key: string | null
  items: OrderItem[]
  delivery: DeliverySummary | null
}

export interface Delivery {
  delivery_id: string
  order_id: string
  carrier_id: string | null
  shipping_cost: string
  distance: string
  promised_delivery_date: string | null
  actual_delivery_date: string | null
  status: DeliveryStatus
  number_of_attempts: number
}

export interface DeliveryEvent {
  event_id: string
  order_id: string
  delivery_id: string
  previous_status: DeliveryStatus | null
  new_status: DeliveryStatus
  event_timestamp: string
}

export interface Tracking {
  delivery: Delivery
  events: DeliveryEvent[]
}

export interface ReturnRequest {
  return_id: string
  order_id: string
  return_reason: string
  return_status: ReturnStatus
  request_timestamp: string
  inventory_restocked_at: string | null
}

export interface ApiErrorPayload {
  error?: { code?: string; message?: string }
  detail?: string | Array<{ msg?: string }>
}

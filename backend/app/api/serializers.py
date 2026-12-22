from __future__ import annotations

from db.models import Customer, Delivery, DeliveryEvent, Order, Product, ReturnRequest

from backend.app.schemas.auth import UserResponse
from backend.app.schemas.catalog import ProductResponse
from backend.app.schemas.deliveries import DeliveryEventResponse, DeliveryResponse
from backend.app.schemas.orders import (
    DeliverySummary,
    OrderItemResponse,
    OrderResponse,
)
from backend.app.schemas.returns import ReturnResponse


def user_response(user: Customer) -> UserResponse:
    return UserResponse.model_validate(user)


def product_response(product: Product) -> ProductResponse:
    return ProductResponse(
        product_id=product.product_id,
        category_id=product.category_id,
        category_name=product.category.name if product.category else None,
        sku=product.sku,
        name=product.name,
        description=product.description,
        price=product.price,
        weight=product.weight,
        stock_quantity=product.stock_quantity,
        is_active=product.is_active,
    )


def order_response(order: Order) -> OrderResponse:
    return OrderResponse(
        order_id=order.order_id,
        order_reference=order.order_reference,
        customer_id=order.customer_id,
        order_date=order.order_date,
        total_amount=order.total_amount,
        currency=order.currency,
        status=order.status,
        idempotency_key=order.idempotency_key,
        items=[
            OrderItemResponse(
                order_item_id=item.order_item_id,
                product_id=item.product_id,
                quantity=item.quantity,
                unit_price=item.unit_price,
            )
            for item in order.items
        ],
        delivery=(
            DeliverySummary(
                delivery_id=order.delivery.delivery_id,
                status=order.delivery.status,
                carrier_id=order.delivery.carrier_id,
                promised_delivery_date=order.delivery.promised_delivery_date,
                actual_delivery_date=order.delivery.actual_delivery_date,
                number_of_attempts=order.delivery.number_of_attempts,
            )
            if order.delivery
            else None
        ),
    )


def delivery_response(delivery: Delivery) -> DeliveryResponse:
    return DeliveryResponse(
        delivery_id=delivery.delivery_id,
        order_id=delivery.order_id,
        carrier_id=delivery.carrier_id,
        shipping_cost=delivery.shipping_cost,
        distance=delivery.distance,
        promised_delivery_date=delivery.promised_delivery_date,
        actual_delivery_date=delivery.actual_delivery_date,
        status=delivery.status,
        number_of_attempts=delivery.number_of_attempts,
    )


def event_response(event: DeliveryEvent) -> DeliveryEventResponse:
    return DeliveryEventResponse(
        event_id=event.event_id,
        order_id=event.order_id,
        delivery_id=event.delivery_id,
        previous_status=event.previous_status,
        new_status=event.new_status,
        event_timestamp=event.event_timestamp,
    )


def return_response(return_request: ReturnRequest) -> ReturnResponse:
    return ReturnResponse(
        return_id=return_request.return_id,
        order_id=return_request.order_id,
        return_reason=return_request.return_reason,
        return_status=return_request.return_status,
        request_timestamp=return_request.request_timestamp,
        inventory_restocked_at=return_request.inventory_restocked_at,
    )

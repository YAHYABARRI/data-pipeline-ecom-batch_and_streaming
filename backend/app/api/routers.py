from __future__ import annotations

from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Header, Query, Response, status
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

from db.models import Customer, UserRole
from db.session import get_db

from backend.app.api.deps import require_roles
from backend.app.api.serializers import (
    delivery_response,
    event_response,
    order_response,
    product_response,
    return_response,
    user_response,
)
from backend.app.core.errors import AppError, forbidden, not_found
from backend.app.core.security import create_access_token
from backend.app.repositories.delivery_repository import (
    get_delivery,
    list_deliveries,
    list_delivery_events,
)
from backend.app.repositories.order_repository import get_order, list_orders
from backend.app.repositories.product_repository import (
    get_product,
    list_categories,
    list_products,
)
from backend.app.repositories.return_repository import list_returns
from backend.app.schemas.auth import LoginRequest, RegisterRequest, TokenResponse, UserResponse
from backend.app.schemas.catalog import CategoryResponse, ProductPage, ProductResponse
from backend.app.schemas.deliveries import (
    DeliveryAttemptCreate,
    DeliveryResponse,
    DeliveryStatusUpdate,
    TrackingResponse,
)
from backend.app.schemas.orders import OrderCreate, OrderResponse
from backend.app.schemas.returns import ReturnCreate, ReturnResponse, ReturnStatusUpdate
from backend.app.services.auth_service import authenticate_customer, register_customer
from backend.app.services.delivery_service import (
    record_delivery_attempt,
    update_delivery_status,
)
from backend.app.services.order_service import create_order
from backend.app.services.return_service import create_return, update_return_status


auth_router = APIRouter(prefix="/auth", tags=["authentication"])
catalog_router = APIRouter(tags=["catalog"])
order_router = APIRouter(tags=["orders"])
delivery_router = APIRouter(tags=["deliveries"])
return_router = APIRouter(tags=["returns"])
health_router = APIRouter(tags=["health"])

CustomerUser = Annotated[Customer, Depends(require_roles(UserRole.CUSTOMER))]
AdminUser = Annotated[Customer, Depends(require_roles(UserRole.ADMIN))]
AnyAuthenticatedUser = Annotated[
    Customer, Depends(require_roles(UserRole.CUSTOMER, UserRole.ADMIN, UserRole.MANAGER))
]


@auth_router.post("/register", response_model=UserResponse, status_code=status.HTTP_201_CREATED)
def register(data: RegisterRequest, session: Session = Depends(get_db)) -> UserResponse:
    return user_response(register_customer(session, data))


@auth_router.post("/login", response_model=TokenResponse)
def login(data: LoginRequest, session: Session = Depends(get_db)) -> TokenResponse:
    user = authenticate_customer(session, data)
    try:
        token = create_access_token(str(user.customer_id), user.role)
    except RuntimeError as error:
        raise AppError(503, "authentication_not_configured", str(error)) from error
    from db.config import get_settings

    return TokenResponse(
        access_token=token,
        expires_in=get_settings().access_token_expire_minutes * 60,
        user=user_response(user),
    )


@auth_router.get("/me", response_model=UserResponse)
def me(user: AnyAuthenticatedUser) -> UserResponse:
    return user_response(user)


@catalog_router.get("/categories", response_model=list[CategoryResponse])
def categories(session: Session = Depends(get_db)) -> list[CategoryResponse]:
    return [CategoryResponse.model_validate(category) for category in list_categories(session)]


@catalog_router.get("/products", response_model=ProductPage)
def products(
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=20, ge=1, le=100),
    category_id: UUID | None = None,
    search: str | None = Query(default=None, max_length=100),
    session: Session = Depends(get_db),
) -> ProductPage:
    values = list_products(
        session,
        category_id=category_id,
        search=search,
        offset=(page - 1) * page_size,
        limit=page_size,
    )
    return ProductPage(
        items=[product_response(product) for product in values],
        page=page,
        page_size=page_size,
    )


@catalog_router.get("/products/{product_id}", response_model=ProductResponse)
def product(product_id: UUID, session: Session = Depends(get_db)) -> ProductResponse:
    value = get_product(session, product_id)
    if value is None:
        raise not_found("Product")
    return product_response(value)


@order_router.post("/orders", response_model=OrderResponse, status_code=status.HTTP_201_CREATED)
def create_order_endpoint(
    data: OrderCreate,
    response: Response,
    user: CustomerUser,
    idempotency_key: Annotated[str | None, Header(alias="Idempotency-Key")] = None,
    session: Session = Depends(get_db),
) -> OrderResponse:
    order, created = create_order(session, user, data, idempotency_key)
    if not created:
        response.status_code = status.HTTP_200_OK
    return order_response(order)


@order_router.get("/orders", response_model=list[OrderResponse])
def orders(
    user: AnyAuthenticatedUser,
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=20, ge=1, le=100),
    session: Session = Depends(get_db),
) -> list[OrderResponse]:
    return [
        order_response(order)
        for order in list_orders(
            session,
            customer=user,
            offset=(page - 1) * page_size,
            limit=page_size,
        )
    ]


@order_router.get("/orders/{order_id}", response_model=OrderResponse)
def order(order_id: UUID, user: AnyAuthenticatedUser, session: Session = Depends(get_db)) -> OrderResponse:
    value = get_order(session, order_id)
    if value is None:
        raise not_found("Order")
    if user.role == UserRole.CUSTOMER.value and value.customer_id != user.customer_id:
        raise forbidden()
    return order_response(value)


@delivery_router.get("/deliveries", response_model=list[DeliveryResponse])
def deliveries(
    user: AnyAuthenticatedUser,
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=20, ge=1, le=100),
    session: Session = Depends(get_db),
) -> list[DeliveryResponse]:
    return [
        delivery_response(delivery)
        for delivery in list_deliveries(
            session,
            customer=user,
            offset=(page - 1) * page_size,
            limit=page_size,
        )
    ]


@delivery_router.get("/deliveries/{delivery_id}", response_model=DeliveryResponse)
def delivery(delivery_id: UUID, user: AnyAuthenticatedUser, session: Session = Depends(get_db)) -> DeliveryResponse:
    value = get_delivery(session, delivery_id)
    if value is None:
        raise not_found("Delivery")
    if user.role == UserRole.CUSTOMER.value and value.order.customer_id != user.customer_id:
        raise forbidden()
    return delivery_response(value)


@delivery_router.patch("/deliveries/{delivery_id}/status", response_model=DeliveryResponse)
def update_status(delivery_id: UUID, data: DeliveryStatusUpdate, user: AdminUser, session: Session = Depends(get_db)) -> DeliveryResponse:
    return delivery_response(update_delivery_status(session, delivery_id, data.status))


@delivery_router.post("/deliveries/{delivery_id}/attempts", response_model=DeliveryResponse)
def add_attempt(delivery_id: UUID, data: DeliveryAttemptCreate, user: AdminUser, session: Session = Depends(get_db)) -> DeliveryResponse:
    return delivery_response(record_delivery_attempt(session, delivery_id, data.failed))


@delivery_router.get("/orders/{order_id}/tracking", response_model=TrackingResponse)
def tracking(order_id: UUID, user: AnyAuthenticatedUser, session: Session = Depends(get_db)) -> TrackingResponse:
    value = get_order(session, order_id)
    if value is None:
        raise not_found("Order")
    if user.role == UserRole.CUSTOMER.value and value.customer_id != user.customer_id:
        raise forbidden()
    if value.delivery is None:
        raise not_found("Delivery")
    delivery_value = get_delivery(session, value.delivery.delivery_id)
    if delivery_value is None:
        raise not_found("Delivery")
    return TrackingResponse(
        delivery=delivery_response(delivery_value),
        events=[event_response(event) for event in list_delivery_events(session, delivery_value.delivery_id)],
    )


@return_router.post("/orders/{order_id}/return", response_model=ReturnResponse, status_code=status.HTTP_201_CREATED)
def request_return(order_id: UUID, data: ReturnCreate, user: CustomerUser, session: Session = Depends(get_db)) -> ReturnResponse:
    return return_response(create_return(session, user, order_id, data))


@return_router.get("/returns", response_model=list[ReturnResponse])
def returns(
    user: AnyAuthenticatedUser,
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=20, ge=1, le=100),
    session: Session = Depends(get_db),
) -> list[ReturnResponse]:
    return [
        return_response(value)
        for value in list_returns(
            session,
            customer=user,
            offset=(page - 1) * page_size,
            limit=page_size,
        )
    ]


@return_router.patch("/returns/{return_id}/status", response_model=ReturnResponse)
def update_return(return_id: UUID, data: ReturnStatusUpdate, user: AdminUser, session: Session = Depends(get_db)) -> ReturnResponse:
    return return_response(update_return_status(session, return_id, data.return_status))


@health_router.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@health_router.get("/health/ready")
def readiness(session: Session = Depends(get_db)) -> dict[str, str]:
    try:
        session.execute(text("SELECT 1"))
    except SQLAlchemyError as error:
        raise AppError(503, "database_unavailable", "PostgreSQL is not ready") from error
    return {"status": "ready", "database": "ok"}

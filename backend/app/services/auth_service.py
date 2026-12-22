from __future__ import annotations

from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from db.models import Customer, UserRole

from backend.app.core.errors import conflict, unauthorized
from backend.app.core.security import hash_password, verify_password
from backend.app.schemas.auth import LoginRequest, RegisterRequest


def register_customer(session: Session, data: RegisterRequest) -> Customer:
    email = str(data.email).lower()
    try:
        with session.begin():
            if session.scalar(select(Customer).where(Customer.email == email)) is not None:
                raise conflict("email_already_registered", "A customer with this email already exists")
            customer = Customer(
                name=data.name.strip(),
                email=email,
                password_hash=hash_password(data.password),
                role=UserRole.CUSTOMER.value,
                phone=data.phone,
                city=data.city,
                address=data.address,
            )
            session.add(customer)
            session.flush()
    except IntegrityError as error:
        session.rollback()
        raise conflict("email_already_registered", "A customer with this email already exists") from error
    return customer


def authenticate_customer(session: Session, data: LoginRequest) -> Customer:
    email = str(data.email).lower()
    customer = session.scalar(select(Customer).where(Customer.email == email))
    if customer is None or not verify_password(data.password, customer.password_hash):
        raise unauthorized("Invalid email or password")
    return customer

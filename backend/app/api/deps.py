from __future__ import annotations

from collections.abc import Callable
from uuid import UUID

from fastapi import Depends
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from sqlalchemy import select
from sqlalchemy.orm import Session

from db.models import Customer, UserRole
from db.session import get_db

from backend.app.core.errors import forbidden, unauthorized
from backend.app.core.security import decode_access_token


bearer_scheme = HTTPBearer(auto_error=False)


def get_current_user(
    credentials: HTTPAuthorizationCredentials | None = Depends(bearer_scheme),
    session: Session = Depends(get_db),
) -> Customer:
    if credentials is None:
        raise unauthorized()
    try:
        payload = decode_access_token(credentials.credentials)
        customer_id = UUID(str(payload["sub"]))
    except (ValueError, KeyError, TypeError) as error:
        raise unauthorized("Invalid or expired access token") from error

    user = session.scalar(select(Customer).where(Customer.customer_id == customer_id))
    if user is None:
        raise unauthorized("Authenticated user no longer exists")

    # Detach before rollback so reading the role does not refresh an expired
    # customer and start another transaction before the mutation service.
    session.expunge(user)
    session.rollback()
    return user


def require_roles(*roles: UserRole) -> Callable[..., Customer]:
    def dependency(user: Customer = Depends(get_current_user)) -> Customer:
        if user.role not in {role.value for role in roles}:
            raise forbidden()
        return user

    return dependency

from __future__ import annotations

from typing import Annotated
from uuid import UUID

from pydantic import BaseModel, ConfigDict, EmailStr, Field

from db.models import UserRole


# Only the seeded logins use the reserved .test domain. Keep normal
# registration on EmailStr and accept these accounts on login and output.
AccountEmail = EmailStr | Annotated[str, Field(pattern=r"^customer(0[1-9]|1[0-9]|20)@example\.test$")]


class RegisterRequest(BaseModel):
    name: str = Field(min_length=2, max_length=160)
    email: EmailStr
    password: str = Field(min_length=8, max_length=128)
    phone: str | None = Field(default=None, max_length=32)
    city: str | None = Field(default=None, max_length=120)
    address: str | None = Field(default=None, max_length=255)


class LoginRequest(BaseModel):
    email: AccountEmail
    password: str = Field(min_length=1, max_length=128)


class UserResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    customer_id: UUID
    name: str
    email: AccountEmail
    phone: str | None
    city: str | None
    address: str | None
    role: UserRole


class TokenResponse(BaseModel):
    access_token: str
    token_type: str = "bearer"
    expires_in: int
    user: UserResponse

from __future__ import annotations

from dataclasses import dataclass


@dataclass
class AppError(Exception):
    status_code: int
    code: str
    message: str


def bad_request(code: str, message: str) -> AppError:
    return AppError(400, code, message)


def unauthorized(message: str = "Authentication is required") -> AppError:
    return AppError(401, "unauthorized", message)


def forbidden(message: str = "You do not have permission for this resource") -> AppError:
    return AppError(403, "forbidden", message)


def not_found(resource: str) -> AppError:
    return AppError(404, "not_found", f"{resource} was not found")


def conflict(code: str, message: str) -> AppError:
    return AppError(409, code, message)

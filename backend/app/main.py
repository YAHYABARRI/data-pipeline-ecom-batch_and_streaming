from __future__ import annotations

from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from db.config import get_settings

from backend.app.api.routers import (
    auth_router,
    catalog_router,
    delivery_router,
    health_router,
    order_router,
    return_router,
)
from backend.app.core.errors import AppError


def create_app() -> FastAPI:
    settings = get_settings()
    origins = [origin.strip() for origin in settings.cors_origins.split(",") if origin.strip()]
    application = FastAPI(
        title="E-commerce Delivery API",
        version="0.3.0",
        description="Transactional API for the E-commerce Delivery Lakehouse platform.",
    )
    application.add_middleware(
        CORSMiddleware,
        allow_origins=origins,
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    @application.exception_handler(AppError)
    async def app_error_handler(_: Request, error: AppError) -> JSONResponse:
        return JSONResponse(
            status_code=error.status_code,
            content={"error": {"code": error.code, "message": error.message}},
        )

    application.include_router(auth_router)
    application.include_router(catalog_router)
    application.include_router(order_router)
    application.include_router(delivery_router)
    application.include_router(return_router)
    application.include_router(health_router)
    return application


app = create_app()

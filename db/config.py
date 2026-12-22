from __future__ import annotations

from functools import lru_cache
from urllib.parse import quote_plus

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Environment-backed database settings.

    The defaults are local-development values only. Deployments must provide
    credentials through environment variables or a secret manager.
    """

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    app_env: str = "development"
    database_url: str | None = None
    postgres_host: str = "localhost"
    postgres_port: int = 5432
    postgres_db: str = "ecommerce"
    postgres_user: str = "ecommerce_app"
    postgres_password: str = "ecommerce_dev_password"
    postgres_replication_user: str = "ecommerce_replication"
    postgres_replication_password: str = "ecommerce_replication_password"
    jwt_secret_key: str | None = None
    jwt_algorithm: str = "HS256"
    access_token_expire_minutes: int = 60
    cors_origins: str = "http://localhost:5173"

    @property
    def sqlalchemy_database_url(self) -> str:
        if self.database_url:
            return self.database_url
        user = quote_plus(self.postgres_user)
        password = quote_plus(self.postgres_password)
        host = self.postgres_host
        return (
            f"postgresql+psycopg://{user}:{password}"
            f"@{host}:{self.postgres_port}/{self.postgres_db}"
        )

    @property
    def psycopg_database_url(self) -> str:
        return self.sqlalchemy_database_url.replace(
            "postgresql+psycopg://", "postgresql://", 1
        )


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()

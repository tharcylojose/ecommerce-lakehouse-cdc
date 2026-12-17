"""Camada de configuração centralizada da API OLTP."""
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    postgres_user: str = "lakehouse"
    postgres_password: str = "lakehouse_pwd"
    postgres_db: str = "ecommerce_oltp"
    postgres_host: str = "localhost"
    postgres_port: int = 5434

    mongo_host: str = "localhost"
    mongo_port: int = 27018
    mongo_db: str = "ecommerce_events"
    mongo_uri: str | None = None

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    @property
    def postgres_async_url(self) -> str:
        return (
            f"postgresql+asyncpg://{self.postgres_user}:{self.postgres_password}"
            f"@{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"
        )

    @property
    def resolved_mongo_uri(self) -> str:
        if self.mongo_uri:
            return self.mongo_uri
        # No host Windows/local usamos directConnection=true para conectar direto ao
        # nó primário exposto sem tentar resolver o hostname interno 'mongo' do Docker.
        return f"mongodb://{self.mongo_host}:{self.mongo_port}/?directConnection=true"


settings = Settings()

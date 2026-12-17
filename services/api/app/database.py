"""Gerenciamento assíncrono de conexões com PostgreSQL (SQLAlchemy) e MongoDB (Motor)."""
from collections.abc import AsyncGenerator

from motor.motor_asyncio import AsyncIOMotorClient, AsyncIOMotorDatabase
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.config import settings

engine = create_async_engine(
    settings.postgres_async_url,
    pool_size=10,
    max_overflow=10,
    pool_pre_ping=True,
)

AsyncSessionLocal = async_sessionmaker(
    bind=engine,
    class_=AsyncSession,
    expire_on_commit=False,
)

mongo_client: AsyncIOMotorClient | None = None


def init_mongo() -> AsyncIOMotorClient:
    global mongo_client
    mongo_client = AsyncIOMotorClient(
        settings.resolved_mongo_uri,
        serverSelectionTimeoutMS=5000,
    )
    return mongo_client


def close_mongo() -> None:
    global mongo_client
    if mongo_client is not None:
        mongo_client.close()
        mongo_client = None


def get_mongo_db() -> AsyncIOMotorDatabase:
    if mongo_client is None:
        init_mongo()
    assert mongo_client is not None
    return mongo_client[settings.mongo_db]


async def get_db_session() -> AsyncGenerator[AsyncSession, None]:
    async with AsyncSessionLocal() as session:
        yield session

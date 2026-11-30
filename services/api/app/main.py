""" Entrypoint da API Transacional Polyglot (FastAPI)."""
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.database import close_mongo, engine, init_mongo
from app.routers import clientes, eventos, observability, pedidos, produtos


@asynccontextmanager
async def lifespan(_: FastAPI) -> AsyncIterator[None]:
    init_mongo()
    yield
    close_mongo()
    await engine.dispose()


app = FastAPI(
    title="E-commerce Polyglot OLTP API",
    description=(
        "Camada transacional unindo PostgreSQL 16 (relacional + WAL CDC) e "
        "MongoDB 7 ReplicaSet (documentos flexíveis + Oplog CDC)."
    ),
    version="0.1.0",
    lifespan=lifespan,
)

app.include_router(observability.router)
app.include_router(clientes.router)
app.include_router(produtos.router)
app.include_router(pedidos.router)
app.include_router(eventos.router)

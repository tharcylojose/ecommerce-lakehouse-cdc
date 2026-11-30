"""Rotas de observabilidade, healthcheck e telemetria OLTP."""
from datetime import UTC, datetime

from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncSession

from app.database import get_db_session, get_mongo_db
from app.models import Cliente, ItemPedido, Pedido, Produto

router = APIRouter(tags=["Observabilidade"])


@router.get("/health")
async def health_check(session: AsyncSession = Depends(get_db_session)) -> dict:
    try:
        await session.execute(text("SELECT 1"))
        pg_status = "healthy"
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"PostgreSQL indisponível: {exc}") from exc

    try:
        mongo_db = get_mongo_db()
        await mongo_db.command("ping")
        mongo_status = "healthy"
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"MongoDB indisponível: {exc}") from exc

    return {
        "status": "ok",
        "timestamp": datetime.now(UTC).isoformat(),
        "services": {
            "postgresql_oltp": pg_status,
            "mongodb_replicaset": mongo_status,
        },
    }


@router.get("/stats/oltp")
async def oltp_stats(session: AsyncSession = Depends(get_db_session)) -> dict:
    clientes_count = await session.scalar(select(func.count()).select_from(Cliente))
    produtos_count = await session.scalar(select(func.count()).select_from(Produto))
    pedidos_count = await session.scalar(select(func.count()).select_from(Pedido))
    itens_count = await session.scalar(select(func.count()).select_from(ItemPedido))
    receita_bruta = await session.scalar(
        select(func.coalesce(func.sum(Pedido.valor_total), 0)).where(Pedido.status != "cancelado")
    )

    mongo_db = get_mongo_db()
    clickstream_total = await mongo_db["clickstream_events"].count_documents({})
    clickstream_chaos = await mongo_db["clickstream_events"].count_documents(
        {"chaos_injected": True}
    )
    reviews_total = await mongo_db["product_reviews"].count_documents({})

    return {
        "timestamp": datetime.now(UTC).isoformat(),
        "postgresql": {
            "clientes": clientes_count or 0,
            "produtos": produtos_count or 0,
            "pedidos": pedidos_count or 0,
            "itens_pedido": itens_count or 0,
            "receita_acumulada_brl": float(receita_bruta or 0),
        },
        "mongodb": {
            "clickstream_events_total": clickstream_total,
            "clickstream_chaos_events": clickstream_chaos,
            "product_reviews_total": reviews_total,
        },
    }

"""Rotas NoSQL (MongoDB) para Clickstream, Avaliações Flexíveis e Webhook Legado (Caos)."""
from datetime import UTC, datetime
from typing import Any

from fastapi import APIRouter, Body, status

from app.database import get_mongo_db
from app.schemas import ClickstreamEventCreate, ProductReviewCreate

router = APIRouter(prefix="/eventos", tags=["Eventos & Reviews (MongoDB NoSQL)"])


@router.post("/clickstream", status_code=status.HTTP_201_CREATED)
async def registrar_clickstream(payload: ClickstreamEventCreate) -> dict[str, str]:
    db = get_mongo_db()
    documento = payload.model_dump()
    documento["criado_em"] = datetime.now(UTC).isoformat()
    documento["chaos_injected"] = False

    res = await db["clickstream_events"].insert_one(documento)
    return {"inserted_id": str(res.inserted_id), "status": "recorded"}


@router.post("/reviews", status_code=status.HTTP_201_CREATED)
async def registrar_review(payload: ProductReviewCreate) -> dict[str, str]:
    db = get_mongo_db()
    documento = payload.model_dump()
    documento["criado_em"] = datetime.now(UTC).isoformat()

    res = await db["product_reviews"].insert_one(documento)
    return {"inserted_id": str(res.inserted_id), "status": "recorded"}


@router.post("/legacy-webhook", status_code=status.HTTP_202_ACCEPTED)
async def ingerir_webhook_legado_sem_validacao(
    raw_payload: dict[str, Any] = Body(
        ...,
        description=(
            "Simula um rastreador mobile/parceiro legado sem validação estrita na borda. "
            "Grava direto no MongoDB schemaless para que o Data Quality Gate (Pandera) "
            "da Fase 3 intercepte anomalias e envie para a Dead Letter Queue / Quarentena."
        ),
    ),
) -> dict[str, str]:
    db = get_mongo_db()
    doc = dict(raw_payload)
    doc.setdefault("criado_em", datetime.now(UTC).isoformat())
    doc["source_channel"] = "legacy_webhook"

    res = await db["clickstream_events"].insert_one(doc)
    return {"inserted_id": str(res.inserted_id), "status": "accepted_raw"}

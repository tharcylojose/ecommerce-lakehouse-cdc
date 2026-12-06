"""Rotas transacionais de Clientes (PostgreSQL) com suporte a mutações SCD Tipo 2."""
import uuid

from fastapi import APIRouter, Depends, HTTPException, Query, status
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.database import get_db_session
from app.models import Cliente
from app.schemas import ClienteCreate, ClienteOut, ClienteUpdate

router = APIRouter(prefix="/clientes", tags=["Clientes (SQL)"])


@router.post("", response_model=ClienteOut, status_code=status.HTTP_201_CREATED)
async def criar_cliente(
    payload: ClienteCreate,
    session: AsyncSession = Depends(get_db_session),
) -> Cliente:
    novo = Cliente(
        nome=payload.nome.strip(),
        email=payload.email.lower().strip(),
        cpf=payload.cpf.strip(),
        cidade=payload.cidade.strip(),
        estado=payload.estado.upper().strip(),
        segmento=payload.segmento,
    )
    session.add(novo)
    try:
        await session.commit()
        await session.refresh(novo)
    except IntegrityError as exc:
        await session.rollback()
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="Email ou CPF já cadastrado.",
        ) from exc
    return novo


@router.get("", response_model=list[ClienteOut])
async def listar_clientes(
    limit: int = Query(default=50, ge=1, le=200),
    session: AsyncSession = Depends(get_db_session),
) -> list[Cliente]:
    stmt = select(Cliente).order_by(Cliente.criado_em.desc()).limit(limit)
    result = await session.scalars(stmt)
    return list(result.all())


@router.patch("/{cliente_id}", response_model=ClienteOut)
async def atualizar_cliente(
    cliente_id: uuid.UUID,
    payload: ClienteUpdate,
    session: AsyncSession = Depends(get_db_session),
) -> Cliente:
    cliente = await session.get(Cliente, cliente_id)
    if not cliente:
        raise HTTPException(status_code=404, detail="Cliente não encontrado.")

    if payload.cidade is not None:
        cliente.cidade = payload.cidade.strip()
    if payload.estado is not None:
        cliente.estado = payload.estado.upper().strip()
    if payload.segmento is not None:
        cliente.segmento = payload.segmento

    await session.commit()
    await session.refresh(cliente)
    return cliente

"""Rotas de Catálogo de Produtos (PostgreSQL) com reajuste dinâmico para SCD Tipo 2."""
import uuid

from fastapi import APIRouter, Depends, HTTPException, status
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.database import get_db_session
from app.models import Produto
from app.schemas import ProdutoCreate, ProdutoOut, ProdutoPrecoUpdate

router = APIRouter(prefix="/produtos", tags=["Produtos (SQL)"])


@router.get("", response_model=list[ProdutoOut])
async def listar_produtos(
    session: AsyncSession = Depends(get_db_session),
) -> list[Produto]:
    stmt = select(Produto).where(Produto.ativo.is_(True)).order_by(Produto.sku)
    result = await session.scalars(stmt)
    return list(result.all())


@router.post("", response_model=ProdutoOut, status_code=status.HTTP_201_CREATED)
async def criar_produto(
    payload: ProdutoCreate,
    session: AsyncSession = Depends(get_db_session),
) -> Produto:
    produto = Produto(
        sku=payload.sku.upper().strip(),
        nome=payload.nome.strip(),
        categoria=payload.categoria.strip(),
        marca=payload.marca.strip(),
        preco_atual=payload.preco_atual,
        custo=payload.custo,
        estoque=payload.estoque,
    )
    session.add(produto)
    try:
        await session.commit()
        await session.refresh(produto)
    except IntegrityError as exc:
        await session.rollback()
        raise HTTPException(status_code=409, detail="SKU já existente.") from exc
    return produto


@router.patch("/{produto_id}/preco", response_model=ProdutoOut)
async def atualizar_preco_e_estoque(
    produto_id: uuid.UUID,
    payload: ProdutoPrecoUpdate,
    session: AsyncSession = Depends(get_db_session),
) -> Produto:
    produto = await session.get(Produto, produto_id)
    if not produto:
        raise HTTPException(status_code=404, detail="Produto não encontrado.")

    produto.preco_atual = payload.preco_atual
    if payload.reposicao_estoque > 0:
        produto.estoque += payload.reposicao_estoque

    await session.commit()
    await session.refresh(produto)
    return produto

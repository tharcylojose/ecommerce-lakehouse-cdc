"""Contratos de entrada e saída (Pydantic v2) para SQL (PostgreSQL) e NoSQL (MongoDB)."""
import uuid
from datetime import datetime
from decimal import Decimal
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, EmailStr, Field

SegmentoLiteral = Literal["bronze", "silver", "gold", "vip"]
StatusPedidoLiteral = Literal["criado", "pago", "enviado", "entregue", "cancelado"]
MetodoPagamentoLiteral = Literal["pix", "cartao_credito", "boleto"]
EventTypeLiteral = Literal[
    "page_view",
    "product_view",
    "search",
    "add_to_cart",
    "remove_from_cart",
    "checkout_start",
    "purchase_completed",
]


# --- Clientes ---
class ClienteCreate(BaseModel):
    nome: str = Field(..., min_length=3, max_length=150)
    email: EmailStr
    cpf: str = Field(..., min_length=11, max_length=14)
    cidade: str = Field(..., min_length=2, max_length=100)
    estado: str = Field(..., min_length=2, max_length=2)
    segmento: SegmentoLiteral = "bronze"


class ClienteUpdate(BaseModel):
    """Atualização parcial (dispara evento UPDATE no CDC para alimentar SCD Tipo 2)."""

    cidade: str | None = Field(default=None, min_length=2, max_length=100)
    estado: str | None = Field(default=None, min_length=2, max_length=2)
    segmento: SegmentoLiteral | None = None


class ClienteOut(BaseModel):
    id: uuid.UUID
    nome: str
    email: str
    cpf: str
    cidade: str
    estado: str
    segmento: str
    criado_em: datetime
    atualizado_em: datetime

    model_config = ConfigDict(from_attributes=True)


# --- Produtos ---
class ProdutoCreate(BaseModel):
    sku: str = Field(..., min_length=3, max_length=40)
    nome: str = Field(..., min_length=3, max_length=180)
    categoria: str = Field(..., min_length=2, max_length=60)
    marca: str = Field(..., min_length=2, max_length=80)
    preco_atual: Decimal = Field(..., gt=0)
    custo: Decimal = Field(..., ge=0)
    estoque: int = Field(default=100, ge=0)


class ProdutoPrecoUpdate(BaseModel):
    """Reajuste dinâmico de preço (alimenta histórico SCD Tipo 2 de produtos)."""

    preco_atual: Decimal = Field(..., gt=0)
    reposicao_estoque: int = Field(default=0, ge=0)


class ProdutoOut(BaseModel):
    id: uuid.UUID
    sku: str
    nome: str
    categoria: str
    marca: str
    preco_atual: Decimal
    custo: Decimal
    estoque: int
    ativo: bool
    criado_em: datetime
    atualizado_em: datetime

    model_config = ConfigDict(from_attributes=True)


# --- Pedidos ---
class ItemPedidoCreate(BaseModel):
    produto_id: uuid.UUID
    quantidade: int = Field(..., gt=0, le=50)


class PedidoCreate(BaseModel):
    cliente_id: uuid.UUID
    metodo_pagamento: MetodoPagamentoLiteral
    valor_frete: Decimal = Field(default=Decimal("0.00"), ge=0)
    valor_desconto: Decimal = Field(default=Decimal("0.00"), ge=0)
    itens: list[ItemPedidoCreate] = Field(..., min_length=1)


class PedidoStatusUpdate(BaseModel):
    status: StatusPedidoLiteral


class ItemPedidoOut(BaseModel):
    id: uuid.UUID
    produto_id: uuid.UUID
    quantidade: int
    preco_unitario: Decimal
    subtotal: Decimal

    model_config = ConfigDict(from_attributes=True)


class PedidoOut(BaseModel):
    id: uuid.UUID
    cliente_id: uuid.UUID
    status: str
    metodo_pagamento: str
    valor_frete: Decimal
    valor_desconto: Decimal
    valor_total: Decimal
    endereco_entrega_cidade: str
    endereco_entrega_estado: str
    criado_em: datetime
    atualizado_em: datetime
    itens: list[ItemPedidoOut]

    model_config = ConfigDict(from_attributes=True)


# --- MongoDB: Clickstream & Reviews (Schema Flexível) ---
class ClickstreamEventCreate(BaseModel):
    session_id: str = Field(..., min_length=6, max_length=64)
    cliente_id: str | None = None
    event_type: EventTypeLiteral
    produto_sku: str | None = None
    categoria: str | None = None
    preco_visualizado: float | None = Field(default=None, gt=0)
    device: Literal["mobile_ios", "mobile_android", "desktop_web"] = "desktop_web"
    utm_source: str = "direct"
    metadata: dict[str, Any] = Field(default_factory=dict)


class ProductReviewCreate(BaseModel):
    produto_sku: str = Field(..., min_length=3, max_length=40)
    cliente_id: str = Field(..., min_length=8)
    nota: int = Field(..., ge=1, le=5)
    titulo: str = Field(..., min_length=3, max_length=120)
    comentario: str = Field(..., min_length=5, max_length=1000)
    atributos_categoria: dict[str, Any] = Field(
        default_factory=dict,
        description="Campos livres que variam por categoria (ex: bateria_horas, tamanho_vestiu)",
    )
    tags: list[str] = Field(default_factory=list)

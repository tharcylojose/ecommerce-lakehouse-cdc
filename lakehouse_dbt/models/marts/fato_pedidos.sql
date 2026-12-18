-- Camada Gold: Fato Pedidos (Grão = 1 linha por pedido) com Point-in-Time SCD2 Join
-- para associar a venda exatamente à versão histórica (cidade/segmento) do cliente na compra.

with pedidos as (
    select * from {{ ref('stg_pedidos') }}
),

resumo_itens as (
    select
        i.pedido_id,
        count(*) as qtd_skus_distintos,
        sum(i.quantidade) as qtd_unidades_total,
        sum(i.subtotal) as subtotal_itens,
        sum(i.quantidade * coalesce(pr.custo, 0)) as custo_produtos_estimado
    from {{ ref('stg_itens_pedido') }} i
    left join {{ ref('stg_produtos') }} pr
        on i.produto_id = pr.produto_id
    group by i.pedido_id
),

cliente_point_in_time as (
    select
        p.pedido_id,
        c.cliente_sk,
        c.segmento as segmento_cliente_na_compra,
        c.cidade as cidade_cadastro_na_compra,
        c.estado as estado_cadastro_na_compra
    from pedidos p
    inner join {{ ref('dim_clientes') }} c
        on p.cliente_id = c.cliente_id
    qualify row_number() over (
        partition by p.pedido_id
        order by
            case
                when p.criado_em >= c.valid_from
                     and (p.criado_em < c.valid_to or c.valid_to is null)
                then 0
                else 1
            end asc,
            c.valid_from asc
    ) = 1
)

select
    p.pedido_id,
    pit.cliente_sk,
    p.cliente_id,
    cal.data_sk,
    p.data_pedido,
    p.status_pedido,
    p.metodo_pagamento,
    pit.segmento_cliente_na_compra,
    p.endereco_entrega_cidade,
    p.endereco_entrega_estado,
    coalesce(ri.qtd_skus_distintos, 0) as qtd_skus_distintos,
    coalesce(ri.qtd_unidades_total, 0) as qtd_unidades_total,
    cast(coalesce(ri.subtotal_itens, 0) as decimal(12, 2)) as subtotal_itens,
    p.valor_frete,
    p.valor_desconto,
    p.valor_total,
    cast(coalesce(ri.custo_produtos_estimado, 0) as decimal(12, 2)) as custo_produtos_estimado,
    cast(
        p.valor_total - p.valor_frete - coalesce(ri.custo_produtos_estimado, 0)
        as decimal(12, 2)
    ) as lucro_bruto_estimado,
    (p.status_pedido != 'cancelado') as pedido_valido,
    p.criado_em,
    p.atualizado_em
from pedidos p
left join resumo_itens ri
    on p.pedido_id = ri.pedido_id
left join cliente_point_in_time pit
    on p.pedido_id = pit.pedido_id
left join {{ ref('dim_calendario') }} cal
    on p.data_pedido = cal.data

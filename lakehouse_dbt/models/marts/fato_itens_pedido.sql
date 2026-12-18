-- Camada Gold: Fato Itens de Pedido (Grão = 1 linha por item vendido) com Point-in-Time SCD2
-- em `dim_produtos` para comparar o preço praticado na venda vs. versão vigente do catálogo.

with itens as (
    select * from {{ ref('stg_itens_pedido') }}
),

pedidos as (
    select
        pedido_id,
        cliente_id,
        status_pedido,
        metodo_pagamento,
        data_pedido,
        criado_em as pedido_criado_em
    from {{ ref('stg_pedidos') }}
),

produto_point_in_time as (
    select
        i.item_pedido_id,
        dp.produto_sk,
        dp.sku,
        dp.categoria,
        dp.marca,
        dp.custo
    from itens i
    inner join {{ ref('dim_produtos') }} dp
        on i.produto_id = dp.produto_id
    qualify row_number() over (
        partition by i.item_pedido_id
        order by
            case
                when i.criado_em >= dp.valid_from
                     and (i.criado_em < dp.valid_to or dp.valid_to is null)
                then 0
                else 1
            end asc,
            dp.valid_from asc
    ) = 1
)

select
    i.item_pedido_id,
    i.pedido_id,
    pit.produto_sk,
    i.produto_id,
    p.cliente_id,
    cal.data_sk,
    p.data_pedido,
    pit.sku,
    pit.categoria,
    pit.marca,
    p.status_pedido,
    p.metodo_pagamento,
    i.quantidade,
    i.preco_unitario,
    cast(coalesce(pit.custo, 0) as decimal(10, 2)) as custo_unitario,
    i.subtotal as receita_bruta_item,
    cast(i.quantidade * coalesce(pit.custo, 0) as decimal(12, 2)) as custo_total_item,
    cast(i.subtotal - (i.quantidade * coalesce(pit.custo, 0)) as decimal(12, 2)) as margem_bruta_item,
    i.criado_em
from itens i
inner join pedidos p
    on i.pedido_id = p.pedido_id
left join produto_point_in_time pit
    on i.item_pedido_id = pit.item_pedido_id
left join {{ ref('dim_calendario') }} cal
    on p.data_pedido = cal.data

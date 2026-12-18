-- Camada Gold: Fato Funil de Conversão Poliglota (MongoDB Clickstream <-> PostgreSQL Pedidos).
-- Mede conversão real de navegação até receita faturada por canal (utm_source) e dispositivo.

with sessoes as (
    select * from {{ ref('int_sessoes_funil') }}
),

pedidos as (
    select
        pedido_id,
        status_pedido,
        metodo_pagamento,
        valor_total
    from {{ ref('stg_pedidos') }}
)

select
    s.session_id,
    s.cliente_id,
    cal.data_sk,
    s.data_sessao,
    s.device,
    s.utm_source,
    s.categoria_interesse,
    s.produto_sku_interesse,
    s.total_eventos_sessao,
    s.duracao_segundos,
    s.atingiu_page_view,
    s.atingiu_product_view,
    s.atingiu_add_to_cart,
    s.atingiu_checkout,
    s.atingiu_compra,
    case
        when p.pedido_id is not null or s.atingiu_compra = 1 then '4_compra_concluida'
        when s.atingiu_checkout = 1 then '3_checkout_iniciado'
        when s.atingiu_add_to_cart = 1 then '2_adicionou_carrinho'
        when s.atingiu_product_view = 1 then '1_visualizou_produto'
        else '0_apenas_page_view'
    end as etapa_maxima_funil,
    (p.pedido_id is not null) as converteu_pedido_sql,
    p.pedido_id,
    p.status_pedido,
    p.metodo_pagamento,
    cast(
        case
            when p.pedido_id is not null and p.status_pedido != 'cancelado'
            then p.valor_total
            else 0.00
        end as decimal(12, 2)
    ) as receita_convertida_brl,
    s.sessao_inicio_em,
    s.sessao_fim_em
from sessoes s
left join pedidos p
    on s.pedido_id_convertido = p.pedido_id
left join {{ ref('dim_calendario') }} cal
    on s.data_sessao = cal.data

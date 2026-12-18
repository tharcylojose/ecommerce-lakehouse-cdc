-- Camada Intermediate: Agrega eventos de clickstream do MongoDB no grão de sessão (1 linha = 1 sessão),
-- mapeando todas as etapas atingidas no funil e o `pedido_id` convertido no PostgreSQL.

select
    session_id,
    max(cliente_id) as cliente_id,
    any_value(device) as device,
    any_value(utm_source) as utm_source,
    any_value(categoria) as categoria_interesse,
    any_value(produto_sku) as produto_sku_interesse,
    min(evento_em) as sessao_inicio_em,
    max(evento_em) as sessao_fim_em,
    cast(min(data_evento) as date) as data_sessao,
    date_diff('second', min(evento_em), max(evento_em)) as duracao_segundos,
    count(*) as total_eventos_sessao,
    max(case when event_type = 'page_view' then 1 else 0 end) as atingiu_page_view,
    max(case when event_type = 'product_view' then 1 else 0 end) as atingiu_product_view,
    max(case when event_type = 'add_to_cart' then 1 else 0 end) as atingiu_add_to_cart,
    max(case when event_type = 'checkout_start' then 1 else 0 end) as atingiu_checkout,
    max(case when event_type = 'purchase_completed' then 1 else 0 end) as atingiu_compra,
    max(pedido_id_associado) as pedido_id_convertido
from {{ ref('stg_clickstream_events') }}
group by session_id

-- Camada Silver: Eventos de navegação (MongoDB) já filtrados pela barreira Pandera na Bronze,
-- extraindo `pedido_id` do JSON de metadados para amarrar NoSQL <-> SQL no funil de conversão.

with raw_cdc as (
    select *
    from read_parquet(
        's3://bronze/source=mongodb/entity=clickstream_events/**/*.parquet',
        hive_partitioning = true,
        union_by_name = true
    )
),

deduplicado as (
    select *
    from raw_cdc
    qualify row_number() over (
        partition by _id
        order by _cdc_ts_ms desc, _kafka_offset desc
    ) = 1
)

select
    _id as evento_id,
    session_id,
    cliente_id,
    event_type,
    upper(trim(produto_sku)) as produto_sku,
    trim(categoria) as categoria,
    cast(preco_visualizado as decimal(10, 2)) as preco_visualizado,
    coalesce(device, 'desktop_web') as device,
    coalesce(utm_source, 'direct') as utm_source,
    coalesce(source_channel, 'api_validated') as source_channel,
    json_extract_string(metadata_json, '$.pedido_id') as pedido_id_associado,
    cast(criado_em as timestamptz) as evento_em,
    cast(cast(criado_em as timestamptz) as date) as data_evento
from deduplicado
where _cdc_op != 'd'

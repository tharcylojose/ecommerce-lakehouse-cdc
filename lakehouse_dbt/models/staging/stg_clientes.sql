-- Camada Silver: Clientes deduplicados de forma idempotente pelo timestamp CDC + offset Kafka.
-- O filtro `_cdc_op != 'd'` ocorre APÓS o ROW_NUMBER para respeitar tombstones de DELETE.

with raw_cdc as (
    select *
    from read_parquet(
        's3://bronze/source=postgresql/entity=clientes/**/*.parquet',
        hive_partitioning = true,
        union_by_name = true
    )
),

deduplicado as (
    select *
    from raw_cdc
    qualify row_number() over (
        partition by id
        order by _cdc_ts_ms desc, _kafka_offset desc
    ) = 1
)

select
    id as cliente_id,
    trim(nome) as nome_cliente,
    lower(trim(email)) as email,
    trim(cpf) as cpf,
    trim(cidade) as cidade_atual,
    upper(trim(estado)) as estado_atual,
    lower(trim(segmento)) as segmento_atual,
    cast(criado_em as timestamptz) as criado_em,
    cast(atualizado_em as timestamptz) as atualizado_em,
    _cdc_op as ultima_operacao_cdc,
    epoch_ms(_cdc_ts_ms) as ultimo_evento_cdc_em
from deduplicado
where _cdc_op != 'd'

-- Camada Silver: Itens de pedido deduplicados com tipagem decimal exata.

with raw_cdc as (
    select *
    from read_parquet(
        's3://bronze/source=postgresql/entity=itens_pedido/**/*.parquet',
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
    id as item_pedido_id,
    pedido_id,
    produto_id,
    cast(quantidade as integer) as quantidade,
    cast(preco_unitario as decimal(10, 2)) as preco_unitario,
    cast(subtotal as decimal(12, 2)) as subtotal,
    cast(criado_em as timestamptz) as criado_em
from deduplicado
where _cdc_op != 'd'

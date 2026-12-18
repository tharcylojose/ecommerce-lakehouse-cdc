-- Camada Silver: Cabeçalho de pedidos consolidando o status mais recente de cada transação.

with raw_cdc as (
    select *
    from read_parquet(
        's3://bronze/source=postgresql/entity=pedidos/**/*.parquet',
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
    id as pedido_id,
    cliente_id,
    lower(trim(status)) as status_pedido,
    lower(trim(metodo_pagamento)) as metodo_pagamento,
    cast(valor_frete as decimal(10, 2)) as valor_frete,
    cast(valor_desconto as decimal(10, 2)) as valor_desconto,
    cast(valor_total as decimal(12, 2)) as valor_total,
    trim(endereco_entrega_cidade) as endereco_entrega_cidade,
    upper(trim(endereco_entrega_estado)) as endereco_entrega_estado,
    cast(criado_em as timestamptz) as criado_em,
    cast(cast(criado_em as timestamptz) as date) as data_pedido,
    cast(atualizado_em as timestamptz) as atualizado_em,
    _cdc_op as ultima_operacao_cdc,
    epoch_ms(_cdc_ts_ms) as ultimo_evento_cdc_em
from deduplicado
where _cdc_op != 'd'

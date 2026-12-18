-- Camada Silver: Catálogo de produtos deduplicado com cálculo de margem unitária e percentual.

with raw_cdc as (
    select *
    from read_parquet(
        's3://bronze/source=postgresql/entity=produtos/**/*.parquet',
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
    id as produto_id,
    upper(trim(sku)) as sku,
    trim(nome) as nome_produto,
    trim(categoria) as categoria,
    trim(marca) as marca,
    cast(preco_atual as decimal(10, 2)) as preco_atual,
    cast(custo as decimal(10, 2)) as custo,
    cast(preco_atual - custo as decimal(10, 2)) as margem_unitaria_atual,
    round(((preco_atual - custo) / nullif(preco_atual, 0)) * 100.0, 2) as margem_percentual_atual,
    cast(estoque as bigint) as estoque_atual,
    cast(ativo as boolean) as ativo,
    cast(criado_em as timestamptz) as criado_em,
    cast(atualizado_em as timestamptz) as atualizado_em,
    _cdc_op as ultima_operacao_cdc,
    epoch_ms(_cdc_ts_ms) as ultimo_evento_cdc_em
from deduplicado
where _cdc_op != 'd'

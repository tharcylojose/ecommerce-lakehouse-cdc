-- Camada Silver: Avaliações de produtos (MongoDB) enriquecidas com faixa de sentimento.

with raw_cdc as (
    select *
    from read_parquet(
        's3://bronze/source=mongodb/entity=product_reviews/**/*.parquet',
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
    _id as review_id,
    upper(trim(produto_sku)) as produto_sku,
    cliente_id,
    cast(nota as integer) as nota,
    case
        when cast(nota as integer) >= 4 then 'positivo'
        when cast(nota as integer) = 3 then 'neutro'
        else 'negativo'
    end as faixa_sentimento,
    trim(titulo) as titulo,
    trim(comentario) as comentario,
    atributos_categoria_json,
    tags_json,
    cast(criado_em as timestamptz) as avaliado_em
from deduplicado
where _cdc_op != 'd'

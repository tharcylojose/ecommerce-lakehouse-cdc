-- Camada Gold: Dimensão Produtos com histórico SCD Tipo 2 (reajustes de preço)
-- enriquecida com métricas agregadas de avaliações vindas do MongoDB (NoSQL).

with reviews_por_sku as (
    select
        produto_sku,
        count(*) as total_avaliacoes,
        round(avg(nota), 2) as nota_media_reviews,
        sum(case when faixa_sentimento = 'positivo' then 1 else 0 end) as reviews_positivos
    from {{ ref('stg_product_reviews') }}
    group by produto_sku
)

select
    snp.dbt_scd_id as produto_sk,
    snp.produto_id,
    snp.sku,
    snp.nome_produto,
    snp.categoria,
    snp.marca,
    snp.preco_atual as preco_vigente,
    snp.custo,
    snp.margem_unitaria_atual as margem_unitaria,
    snp.margem_percentual_atual as margem_percentual,
    snp.ativo,
    coalesce(rev.total_avaliacoes, 0) as total_avaliacoes,
    coalesce(rev.nota_media_reviews, 0.00) as nota_media_reviews,
    coalesce(rev.reviews_positivos, 0) as reviews_positivos,
    snp.dbt_valid_from as valid_from,
    snp.dbt_valid_to as valid_to,
    (snp.dbt_valid_to is null) as eh_versao_atual
from {{ ref('snp_produtos_scd2') }} snp
left join reviews_por_sku rev
    on snp.sku = rev.produto_sku

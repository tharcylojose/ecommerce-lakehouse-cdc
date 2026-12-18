{% snapshot snp_produtos_scd2 %}

{{
    config(
        unique_key='produto_id',
        strategy='check',
        check_cols=['preco_atual', 'categoria', 'ativo'],
        invalidate_hard_deletes=True
    )
}}

select
    produto_id,
    sku,
    nome_produto,
    categoria,
    marca,
    preco_atual,
    custo,
    margem_unitaria_atual,
    margem_percentual_atual,
    ativo,
    criado_em,
    atualizado_em
from {{ ref('stg_produtos') }}

{% endsnapshot %}

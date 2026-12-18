{% snapshot snp_clientes_scd2 %}

{{
    config(
        unique_key='cliente_id',
        strategy='check',
        check_cols=['cidade_atual', 'estado_atual', 'segmento_atual'],
        invalidate_hard_deletes=True
    )
}}

select
    cliente_id,
    nome_cliente,
    email,
    cpf,
    cidade_atual,
    estado_atual,
    segmento_atual,
    criado_em,
    atualizado_em
from {{ ref('stg_clientes') }}

{% endsnapshot %}

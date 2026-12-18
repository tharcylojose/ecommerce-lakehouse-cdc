-- Camada Gold: Dimensão Clientes com histórico temporal SCD Tipo 2 (dbt snapshot).
-- Cada alteração de cidade, estado ou segmento gera uma nova versão com `cliente_sk` própria.

select
    dbt_scd_id as cliente_sk,
    cliente_id,
    nome_cliente,
    email,
    cpf,
    cidade_atual as cidade,
    estado_atual as estado,
    segmento_atual as segmento,
    criado_em as cliente_desde_em,
    dbt_valid_from as valid_from,
    dbt_valid_to as valid_to,
    (dbt_valid_to is null) as eh_versao_atual
from {{ ref('snp_clientes_scd2') }}

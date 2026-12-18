-- Camada Gold: Dimensão Calendário (Star Schema) gerada nativamente no DuckDB.

with serie_datas as (
    select cast(unnest(
        generate_series(date '2025-01-01', date '2027-12-31', interval 1 day)
    ) as date) as data_dia
)

select
    cast(strftime(data_dia, '%Y%m%d') as integer) as data_sk,
    data_dia as data,
    cast(extract(year from data_dia) as integer) as ano,
    cast(extract(month from data_dia) as integer) as mes,
    cast(extract(quarter from data_dia) as integer) as trimestre,
    cast(extract(day from data_dia) as integer) as dia_mes,
    cast(extract(isodow from data_dia) as integer) as dia_semana_iso,
    extract(isodow from data_dia) in (6, 7) as eh_fim_de_semana,
    strftime(data_dia, '%Y-%m') as ano_mes
from serie_datas

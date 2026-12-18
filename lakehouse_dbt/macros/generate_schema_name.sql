{#
  Sobrescreve generate_schema_name padrão do dbt para usar exatamente os nomes
  limpos da Arquitetura Medallion (`silver`, `silver_snapshots` e `gold`) em vez
  de prefixar com `main_silver` ou `main_gold`.
#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}

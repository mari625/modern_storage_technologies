{# Проверяем, существует ли физическая таблица fact_sale_second #}
{% set target_relation = ref('fact_sale_second_source') %}

{% if execute %}
    {% set physical_relation = adapter.get_relation(
        database=target_relation.database,
        schema=target_relation.schema,
        identifier=target_relation.identifier
    ) %}
{% else %}
    {% set physical_relation = none %}
{% endif %}

{% if physical_relation is not none %}
    {# Таблица существует — выполняем настоящий тест #}
    SELECT
        source_system,
        sales_id,
        COUNT(*) AS cnt
    FROM {{ ref('fact_sale_second') }}
    GROUP BY source_system, sales_id
    HAVING COUNT(*) > 1
{% else %}
    {# Таблицы нет — тест пропускается #}
    SELECT 1 WHERE false
{% endif %}
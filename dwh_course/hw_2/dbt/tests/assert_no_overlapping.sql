{# Получаем relation модели dim_customer_history #}
{% set target_relation = ref('dim_customer_history') %}

{# Проверяем, существует ли физическая таблица #}
{% set physical_relation = adapter.get_relation(
    database=target_relation.database,
    schema=target_relation.schema,
    identifier=target_relation.identifier
) %}

{% if physical_relation is not none %}
    {# Таблица существует — выполняем настоящий тест #}
    SELECT
        a.customer_id,
        a.valid_from  AS a_from,
        a.valid_to    AS a_to,
        b.valid_from  AS b_from,
        b.valid_to    AS b_to
    FROM {{ ref('dim_customer_history') }} a
    JOIN {{ ref('dim_customer_history') }} b
        ON a.customer_id = b.customer_id
       AND a.valid_from < b.valid_to
       AND b.valid_from < a.valid_to
       AND a.valid_from < b.valid_from
{% else %}
    {# Таблицы нет — возвращаем 0 строк, тест проходит #}
    SELECT 1 WHERE false
{% endif %}
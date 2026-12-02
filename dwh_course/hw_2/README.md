# ELT-пайплайн для Grocery Sales

локальный ELT-пайплайн на PostgreSQL + dbt + Airflow.

## 1. Требование и модель

**Источник:**

Grocery Sales Database (Kaggle). [www.kaggle.com/code/ftmhxp/grocery-sales-eda/input]

**Срез:**

- Факт `sales.csv`: 2 000 случайных строк за 1–7 марта 2018 (`random_state=42`).
- Измерения: целиком, без среза.

**Поля и единицы измерения:**

— **Таблица  sales:**

| Key	| Column Name	| Data Type |	Description |
|---|---|---|---|
| PK	| SalesID |	INT |	Unique identifier for each sale. |
| FK |	SalesPersonID	| INT	| Employee | responsible for the sale. |
| FK	| CustomerID	| INT	| Customer making the purchase. |
| FK	| ProductID	| INT	| Product being sold. |
|	| Quantity	| INT |	Number of units sold. |
|	| Discount |	DECIMAL(10,2) |	Discount applied to the sale. |
|	| TotalPrice	| DECIMAL(10,2) |	Final sale price after discounts. |
|	| SalesDate |	DATETIME |	Date and time of the sale. |

Временная зона не указана, поэтому временные данные используются только с точностью до даты, без указания времени.

В срезе датасета приведен не полный набор признаков оригинального датасета

—  **Таблица products:**

| Key	| Column Name |	Data  Type |	Description |
|---|---|---|---|
| PK	| ProductID |	INT |	Unique identifier for each product. |
|	| ProductName |	VARCHAR(45) |	Name of the product. |
|	| Price |	DECIMAL(4,0) |	Price per unit of the product. |
|	| CategoryID |	INT |	Unique identifier for category. |
|	| Class |	VARCHAR(15)	| Classification of the product. |
|	| ModifyDate	| DATE |	Last modified date. |
|	| Resistant |	VARCHAR(15) |	Product resistance category. |
|	| IsAllergic	| VARCHAR |	denotes whether the item contains common allergens. |
|	| VitalityDays	| DECIMAL(3,0) |	Product vital type classification.

— **Таблица customers:**

| Key	| Column Name	| Data Type	| Description |
|---|---|---|---|
| PK	| CustomerID	| INT	| Unique identifier for each customer. |
|	| FirstName |	VARCHAR(45)	| Customer's first name. |
|	| MiddleInitial |	VARCHAR(1) |	Customer's middle initial (if applicable). |
|	| LastName |	VARCHAR(45)	| Customer's last name. |
|	| Address	| VARCHAR(90) |	Customer's street address. |
|  |	CityID	| INT	| Reference to the city where the customer resides. |

—**Таблица employees:**

| Key	| Column Name	| Data Type	| Description |
|---|---|---|---|
| PK	| EmployeeID	| INT	| Unique identifier for each employee. |
|	| FirstName |	VARCHAR(45) |	First name of the employee. |
|	| MiddleInitial	| VARCHAR(1) |	Middle initial of the employee. |
| 	| LastName |	VARCHAR(45) |	Last name of the employee. |
|	| BirthDate	| DATE	| Date of birth of the employee. |
|	| Gender |	VARCHAR(10) |	Gender of the employee. |
| 	| CityID |	INT	| Unique identifier for the city where the employee lives. |
|	| HireDate |	DATE |	Date when the employee was hired. |


**Особенности данных**

В данных колонка `TotalPrice` в источнике содержит нули (дефект датасета). Выручка считается как `Quantity * Price * (1 - Discount)`.

**Потребитель:**

Аналитик розничной сети.

**Вопросы:**

1. Как распределяется выручка по категориям товаров?
2. Как меняется выручка по дням?

**MVP:** 

Витрина `mart_sales_by_category_day` — выручка и количество по «день × категория».

**Гранулярность:** 

Одна строка факта = одна транзакционная позиция.

**Схема «звезда»:**

                   факт
                 -------
                 |sales|
                 -------
      /             |             \
------------- -------------- --------------
|dim_product| |dim_customer| |dim_employee|
------------- -------------- --------------

**Агрегатная витрина:**
`mart_sales_by_category_day` — агрегирует факт по `sales_date` и `category_id`, считает `SUM(revenue)`, `SUM(quantity)`, `COUNT(DISTINCT sales_id)`.


**Ключи и кардинальность связей:**

| Связь | Тип | Кардинальность |
|---|---|---|
| `fact_sale.sales_id` | PK факта (натуральный) | — |
| `fact_sale.product_key` → `dim_product.product_key` | FK → PK | Many-to-One |
| `fact_sale.customer_key` → `dim_customer.customer_key` | FK → PK | Many-to-One |
| `fact_sale.employee_key` → `dim_employee.employee_key` | FK → PK | Many-to-One |

**Почему «звезда»:**

- Схема оптимизирована для аналитических запросов (OLAP): минимум JOIN'ов, быстрая агрегация.
- Интуитивно понятна потребителю: факт = цифры, измерения = контекст.
- Естественно ложится на dbt: staging → dims → fact → mart.

**Какие задачи потребовали бы другого подхода:**

- **Транзакционная система (OLTP):** если бы нужно было обеспечить ACID при вставке каждой продажи в реальном времени, использовалась бы нормализованная модель (3NF).
- **Анализ иерархий с глубокой вложенностью:** если бы у товаров было много уровней категорий, возможно, потребовалась бы «снежинка» (Snowflake) для экономии места.

**История атрибутов (SCD):**

В данном срезе история атрибутов **не нужна**:

- Период короткий (7 дней), атрибуты клиентов и товаров не успевают измениться.
- Вопросы к данным не требуют глубокого анализа.

История потребовалась бы, например, для вопроса:

«Как менялась выручка по клиентам после смены их сегмента?» — тогда использовался бы SCD Type 2.

Все поля в модели взяты **напрямую из источника**:

- `SalesID`, `CustomerID`, `ProductID`, `SalesPersonID`, `SalesDate`, `Quantity`, `Discount`, `Price` — из `sales.csv`.
- Атрибуты измерений — из `customers.csv`, `products.csv`, `employees.csv`.

## 2. Работающий ELT

**Скрипт среза:** 

`data/slicing.py`

- Читает оригинальные CSV из `data/source/`.
- Фильтрует `sales.csv` по дате (1–7 марта 2018) и делает случайную выборку 2 000 строк (`random_state=42`).
- Копирует измерения целиком.
- Проверяет orphaned keys.
- Считает MD5 для фиксации входа.

**Запуск:**

```bash
python data/slicing.py

**Статистика по срезу:**

--- Sales slice ---
Rows:             2000
Date range:       2018-03-01 → 2018-03-07
Unique dates:     7
Unique customers: 1984
Unique products:  449
Unique employees: 23
Total quantity:   26586
Total discount:   62.7000
Avg discount:     0.0314
Discount min/max: 0.0 / 0.2

--- Orphaned FK check ---
Orphan customers: 0
Orphan products:  0
Orphan employees: 0

**MD5:**

sales.csv: da2895a4eeaa3376c2702d939fa7bf5e

**Загрузка в Postgres:**

Загрузка осуществляется с помощью скрипта scripts/load_raw.py. Скрипт создает схему raw и загружает полученные raw csv-файлы. Скрипт гарантирует идемпотентность.

**dbt**

Пайплайн организован по слоям Raw → Staging → Marts. Отдельная схема для каждого слоя в одной базе `dwh`.

| Слой | Схема в Postgres | Что содержит | Материализация |
|---|---|---|---|
| **Raw** | `raw` | Сырые CSV, загруженные как есть | Таблицы |
| **Staging** | `staging` | Очистка, приведение типов, переименование | VIEW |
| **Marts** | `marts` | Измерения, факт, витрина | TABLE |


**Преобразования типов (staging):**

| Модель | Преобразование |
|---|---|
| stg_sales | `SalesDate::date`, `Quantity::int`, `Discount::numeric(10,2)` |
| stg_products | `Price::numeric(10,2)` |
| stg_employees | `BirthDate::date` |
| stg_customers | без преобразований (текстовые поля) |

**Обработка повторов:**

Повторы в raw обрабатываются в staging через `ROW_NUMBER()`. Это гарантирует: если в источнике появится дубликат SalesID, в staging попадёт только одна (актуальная) запись.

**Выбор актуального состояния:**

Актуальной считается запись с наибольшим SalesDate (или source_version, если есть). В нашем случае — последняя по дате.

**Зависимости:**

Внутри проекта: {{ ref('...') }} — например, fact_sale ссылается на dim_product.

Внешние таблицы: {{ source('raw', '...') }} — описаны в sources.yml внутри schema.yml.

| Логический слой | Физическая схема | Таблицы | Материализация |
|---|---|---|---|
| Raw | raw | sales, products, customers, employees | TABLE |
| ODS (staging) | staging | stg_sales, stg_products, stg_customers, stg_employees | VIEW |
| DDS (marts) | marts | dim_product, dim_customer, dim_employee, fact_sale | TABLE |
| Витрина | marts | mart_sales_by_class_day | TABLE |

**SQL-запросы**

Проверки выполняются через `psql` в контейнере Postgres. SQL-файлы
лежат в `sql_checks_dbt/` и монтируются в контейнер.

**Запуск:**
```bash
docker-compose exec postgres psql -U hse2026 -d dwh -f /sql_checks_dbt/revenue_by_category.sql
docker-compose exec postgres psql -U hse2026 -d dwh -f /sql_checks_dbt/revenue_by_date.sql
```

Результаты SQL сверены с независимым расчётом на исходном CSV
через `scripts/verify_query.py`.

**Вопрос:** какие классы товаров приносят наибольшую выручку за 1–7 марта 2018?

**Результат (SQL):**

 product_class |  revenue  
---------------+-----------
 High          | 440464.41
 Low           | 438638.55
 Medium        | 440411.14
(3 rows)


**Наблюдение:** выручка по классам распределена почти равномерно —
High, Medium и Low отличаются менее чем на 0.5%.

**Вопрос:** как меняется выручка по дням внутри периода?

**Результат (SQL):**

 sales_date |  revenue  
------------+-----------
 2018-03-01 | 181262.76
 2018-03-02 | 216933.86
 2018-03-03 | 196856.12
 2018-03-04 | 167315.59
 2018-03-05 | 187708.50
 2018-03-06 | 205914.27
 2018-03-07 | 163523.00
(7 rows)



**Результат (pandas) — по классам:**

  product_class    revenue
0          High  440464.41
1           Low  438638.55
2        Medium  440411.14

**Результат (pandas) — по дням:**

   sales_date    revenue
0  2018-03-01  181262.76
1  2018-03-02  216933.86
2  2018-03-03  196856.12
3  2018-03-04  167315.59
4  2018-03-05  187708.50
5  2018-03-06  205914.27
6  2018-03-07  163523.00

**Структура DAG:**

load_raw → dbt_run → dbt_test → publish

**Разделение кандидата и публикации в DAG-е:**

DAG `grocery_elt` разделяет две стадии:
1. `dbt_run` — материализует витрину в `candidate` — это кандидат.
2. `publish` — копирует кандидата в `public.published_sales` — это публикация.

`publish` зависит от `dbt_test`. Если тест упал — Airflow не запускает
`publish`. Кандидат обновлён, но публикация не состоялась.
Потребитель видит предыдущую корректную версию.

Ниже скриншот прокрашенного DAG

[!Green DAG](images/green_dag.png)

При ежедневном расписании: если бы DAG запускался ежедневно, при запуске 8 марта обрабатывался бы день 7 марта ({{ ds }} = 2026-03-08 → обрабатывается 2026-03-07). Дата запуска не подменяет дату события — SalesDate берётся из данных.

**Роли инструментов:**

| Инструмент | Роль |
|---|---|
| Postgres | Выполняет SQL, хранит данные, обеспечивает транзакции |
| dbt | Описывает преобразования и проверки (декларативно) |
| Airflow | Управляет запуском, ретраями, расписанием |
| Python | Загружает raw-данные, делает срез |

**Почему ELT, а не ETL:**

Путь данных в проекте:

1. Extract — `slicing.py` читает CSV из источника.
2. Load — `load_raw.py` грузит их в схему `raw` как есть, без преобразований.
3. Transform — dbt выполняет SQL-модели внутри Postgres.

Это ELT (Extract → Load → Transform), а не ETL (Extract → Transform → Load).

**Почему не ETL:**

1. Postgres делает быстро и надёжно JOIN'ы, агрегации, оконные функции. Выносить преобразования в Python (pandas) нет смысла: медленнее и сложнее в отладке.

2. dbt описывает преобразования как SQL-модели, которые выполняются **внутри базы. Без ELT dbt был бы не нужен.

3. В ETL данные преобразуются «на лету» в Python сырые данные не сохраняются. Если в формуле ошибка, пересчитать нельзя — нужна повторная выгрузка из источника. В ELT сырые данные лежат в `raw`, и любой слой можно пересчитать из тех же данных.

4. Промежуточные слои (`raw` → `staging` → `marts`) видны через SQL. В ETL промежуточные данные живут в памяти Python — их негде посмотреть.

5. Проще масштабировать. Если данных станет в 10 раз больше — Postgres справится. В ETL пришлось бы переписывать Python-скрипты.

## 3. Четыре диагностических случая

Все эксперименты проводились на синтетических фикстурах из папки
`fixtures/`. После каждого эксперимента данные откатывались,
и пайплайн возвращался в корректное состояние.

**Общий подход:**
1. Вернуть корректное состояние (`experiments.py rollback all`).
2. Применить фикстуру (`run_experiment.py apply <case>`).
3. Запустить `dbt run` + `dbt test`.
4. Наблюдать результат.
6. Откатить (`run_experiment.py rollback <case>`).

**Случай 1: Дубликат**

**Изменённые строки:** в `raw.sales` добавлена строка с `SalesID = 911287`,
которая дублирует уже существующую запись. Фикстура:
`fixtures/duplicate.csv`.

**Прогноз:**
- Тест `unique` на `sales_id` не упадёт.
- В `fact_sale` не должно быть двух строк с `sales_id = 911287`.
- Меры (`revenue`, `quantity`) не должны удвоиться.

**Наблюдение:**

| Проверка | Результат |
|---|---|
| `dbt test` | завершился успешно `(PASS=33, ERROR=0)` |
| `SELECT COUNT(*) FROM dbt_dev_candidate.fact_sale WHERE sales_id = 911287` | 1 |
| `SUM(revenue)` до/после | не изменилось |

**Объяснение:** 

в `stg_sales.sql` используется
`ROW_NUMBER() OVER (PARTITION BY "SalesID" ORDER BY "SalesDate" DESC)`,
который выбирает только одну (актуальную) запись для каждого `SalesID`.
Дубликат отсеивается на уровне staging — в факт попадает одна строка.

**Подтверждение:**

Запрос и его результат можно видеть на скрине ниже:

[!Experiment Duplicate](images/experiment_duplicate.png)

Все ключи и меры витрины сохраняются, так как таблица фактов для sales не изменилась.

**Последовательность команд для воспроизведения:**

```bash
# 1. Возврат к исходному состоянию
docker compose exec airflow python /opt/airflow/scripts/run_experiment.py rollback all

# 2. Применение фикстуры
docker compose exec airflow python /opt/airflow/scripts/run_experiment.py apply duplicate

# 3. Расчет
docker compose exec airflow bash -c "cd /opt/airflow/dbt && dbt run --profiles-dir ."

# 4. Проверка
docker compose exec airflow bash -c "cd /opt/airflow/dbt && dbt test --profiles-dir ."

# 5. Доказательство
docker compose exec postgres psql -U hse2026 -d dwh -c "SELECT COUNT(*) FROM dbt_dev_candidate.fact_sale WHERE sales_id = 911287;"

# 6. Возврат к исходному состоянию
docker compose exec airflow python /opt/airflow/scripts/run_experiment.py rollback duplicate
```


**Случай 2: Пересечение истории**

**Изменённые строки:** 

создана синтетическая таблица
`raw.customer_history_synthetic` с двумя версиями сегмента клиента,
интервалы которых пересекаются в мае 2018. Фикстура:
`fixtures/overlap.csv`.

**Допущение:**

`dim_customer_history` — отдельная модель,
не связанная с основным пайплайном. Она существует только для
проверки теста `assert_no_overlapping_intervals`.

**Прогноз:**

- Тест `assert_no_overlapping_intervals` упадёт.
- Задача `publish` в DAG-е не запустится — публикация заблокирована.
- `public.published_sales` не изменится.

**Наблюдение:**

| Проверка | Результат |
|---|---|
| `dbt test --select assert_no_overlapping_intervals` | `FAIL 1` |
| Статус `publish` в Airflow | не запускался |
| `MAX(published_at)` до/после | не изменилось |

**Объяснение:** 

Пересекающиеся интервалы нарушают целостность измерения — потребитель не может однозначно определить,
какая версия атрибута действует на дату события. Тест ловит это
и падает. Airflow не пускает `publish`, потому что `dbt_test` упал. Проверить это можно, посмотрев дату публикации в витрине `public.published_sales`, которая останется прежней.

**Подтверждение:**

Результаты запроса к витрине до применения фикстуры.

[!Experiment Overlap 1](images/experiment_overlap_1.png)

Результаты запроса к витрине после применения фикстуры. Дата и время публикации не изменилась.

[!Experiment Overlap 2](images/experiment_overlap_2.png)

Падение тестов (`assert_no_overlapping`) после применения фикстуры и две версии атрибута:

[!Experiment Overlap 4](images/experiment_overlap_4.png)

**Последовательность команд для воспроизведения:**

```bash
# 1. Возврат к исходному состоянию
docker compose exec airflow python /opt/airflow/scripts/run_experiment.py rollback all

# 2. Применение фикстуры
docker compose exec airflow python /opt/airflow/scripts/run_experiment.py apply overlap

# 3. Расчет
docker compose exec -T airflow bash -c "cd /opt/airflow/dbt && dbt run --profiles-dir . --select dim_customer_history --vars '{run_experiments_overlap: true}'"

# 4. Проверка
docker compose exec -T airflow bash -c "cd /opt/airflow/dbt && dbt test --profiles-dir . --select dim_customer_history --vars '{run_experiments_overlap: true}'"

# 5. Доказательство
docker-compose exec postgres psql -U hse2026 -d dwh -c "
SELECT customer_id, value, valid_from, valid_to
FROM raw.customer_history_synthetic
WHERE customer_id = 42
  AND '2018-05-15'::date >= valid_from
  AND ('2018-05-15'::date < valid_to OR valid_to IS NULL);
"

# 6. Возврат к исходному состоянию
docker compose exec airflow python /opt/airflow/scripts/run_experiment.py rollback overlap
```


**Случай 3: Позднее исправление**

**Изменённые строки:**

Для `SalesID = 911287` изменено `Quantity` с `16` на `11`, бизнес-дата (`SalesDate`) сохранена. Фикстура: `fixtures/late.csv`.

**Прогноз:**

- Витрина пересчитывается — агрегаты класса меняются.
- Повторное применение того же исправления не удваивает результат.
- Количество строк в витрине не меняется.

**Наблюдение (доказательство):**

| Этап | `fact_sale` (id=911287) | Витрина (02.03.2018, High) |
|---|---|---|
| **Baseline (До)** | `quantity=16`, `revenue=1089.76` | `total_revenue = 64052.87`, `total_quantity = 1257` |
| **После 1-го исправления** | `quantity=11`, `revenue=749.21` | `total_revenue = 63712.32`, `total_quantity = 1252` |
| **После 2-го исправления** | `quantity=11`, `revenue=749.21` | `total_revenue = 63712.32`, `total_quantity = 1252` |


**Объяснение:**

- `UPDATE raw.sales SET "Quantity" = 11 WHERE "SalesID" = 911287` заменяет значение, а не добавляет.
- `fact_sale` материализуется как `table`, поэтому `dbt run` полностью пересоздаёт её из `raw.sales`. Дублирования нет.
- Витрина `mart_sales_by_class_day` агрегирует `fact_sale`, поэтому агрегаты пересчитываются.


**Подтверждение:**

Результат запроса к fact_sales и агрегату до обновления.

[!Experiment Late 1](images/experiment_late_1.png)

[!Experiment Late 1_1](images/experiment_late_1_1.png)

Результат запроса к fact_sales и агрегату после первого обновления.

[!Experiment Late 2](images/experiment_late_2.png)

[!Experiment Late 2_1](images/experiment_late_2_1.png)

Результат запроса к fact_sales и агрегату после второго обновления.

[!Experiment Late 3](images/experiment_late_3.png)

[!Experiment Late 3_1](images/experiment_late_3_1.png)


**Последовательность команд для воспроизведения:**

```bash
# 1. Возврат к исходному состоянию
docker compose exec airflow python /opt/airflow/scripts/run_experiment.py rollback all

# 2. Проверка факта и агрегата
docker compose exec postgres psql -U hse2026 -d dwh -c "
SELECT sales_id, quantity 
FROM dbt_dev_candidate.fact_sale
WHERE sales_id = 911287;
"

docker compose exec postgres psql -U hse2026 -d dwh -c "
SELECT total_revenue, total_quantity 
FROM dbt_dev_candidate.mart_sales_by_class_day 
WHERE sales_date = '2018-03-02' AND product_class = 'High';
"

# 3. Применение фикстуры
docker compose exec airflow python /opt/airflow/scripts/run_experiment.py apply late

# 4. Расчет
docker compose exec airflow bash -c "cd /opt/airflow/dbt && dbt run --profiles-dir ."

# 5. Проверка
docker compose exec airflow bash -c "cd /opt/airflow/dbt && dbt test --profiles-dir ."

# 6. Доказательство
docker compose exec postgres psql -U hse2026 -d dwh -c "
SELECT sales_id, quantity 
FROM dbt_dev_candidate.fact_sale
WHERE sales_id = 911287;
"

docker compose exec postgres psql -U hse2026 -d dwh -c "
SELECT total_revenue, total_quantity 
FROM dbt_dev_candidate.mart_sales_by_class_day 
WHERE sales_date = '2018-03-02' AND product_class = 'High';
"

# 7. Расчет
docker compose exec airflow bash -c "cd /opt/airflow/dbt && dbt run --profiles-dir ."

# 8. Проверка
docker compose exec airflow bash -c "cd /opt/airflow/dbt && dbt test --profiles-dir ."

# 9. Доказательство
docker compose exec postgres psql -U hse2026 -d dwh -c "
SELECT sales_id, quantity 
FROM dbt_dev_candidate.fact_sale
WHERE sales_id = 911287;
"

docker compose exec postgres psql -U hse2026 -d dwh -c "
SELECT total_revenue, total_quantity 
FROM dbt_dev_candidate.mart_sales_by_class_day 
WHERE sales_date = '2018-03-02' AND product_class = 'High';
"

# 10. Возврат к исходному состоянию
docker compose exec airflow python /opt/airflow/scripts/run_experiment.py rollback late
```



**Случай 4: Второй источник**

**Изменённые строки:** 

Создана синтетическая таблица
`raw.sales_second_source` с записью `SalesID = 911287` из системы
`source_b`. Тот же `SalesID = 911287` уже существует в `raw.sales`
(из `source_a`). Фикстура: `fixtures/second_source.csv`.

**Прогноз:**

- Две сущности с одинаковым `SalesID` не сливаются.
- Глобальный ключ — составной: `(source_system, sales_id)`.
- В `fact_sale_second` — две строки: одна из `source_a`, другая
  из `source_b`.

**Наблюдение:**

| source_system | sales_id | quantity |
|---|---|---|
| source_a | 911287 | 16 |
| source_b | 911287 | 5 |

**Объяснение:**

- Глобальный ключ факта — составной `(source_system, sales_id)`,
  а не только `sales_id`.
- `UNION ALL` сохраняет обе строки — сущности не сливаются.
- Тест `assert_unique_source_key` проверяет уникальность составного
  ключа и проходит.

**Подтверждение:**

Скрин с результатом объединения сущностей:

[!Experiment Second Source](images/experiment_second_source.png)

**Ограничение эксперимента:** `fact_sale_second_source` — временная модель,
не участвующая в основном пайплайне. Она нужна только для проверки
идентификации сущностей из разных источников.


**Последовательность команд для воспроизведения:**

```bash
# 1. Возврат к исходному состоянию
docker compose exec airflow python /opt/airflow/scripts/run_experiment.py rollback all

# 2. Применение фикстуры
docker compose exec airflow python /opt/airflow/scripts/run_experiment.py apply second_source

# 3. Расчет
docker compose exec -T airflow bash -c "cd /opt/airflow/dbt && dbt run --profiles-dir . --select fact_sale_second_source --vars '{run_experiments_second_source: true}'"

# 4. Проверка
docker compose exec -T airflow bash -c "cd /opt/airflow/dbt && dbt test --profiles-dir ."

# 5. Доказательство
docker compose exec postgres psql -U hse2026 -d dwh -c "
SELECT source_system, sales_id, quantity, sales_date FROM dbt_dev_candidate.fact_sale_second_source ORDER BY source_system;
"

# 6. Возврат к исходному состоянию
docker compose exec airflow python /opt/airflow/scripts/run_experiment.py rollback second_source
```

**Сводная таблица**

| Случай | Что меняем | Что доказываем | Результат |
|---|---|---|---|
| **Дубликат** | Дублируем `SalesID` в raw | Лишний факт не возникает | `FAIL unique`, `COUNT = 1` |
| **Пересечение истории** | Два пересекающихся интервала | Публикация блокируется | `FAIL`, `publish` не запущен |
| **Позднее исправление** | Меняем `Quantity` | Повтор не удваивает | `COUNT = 1`, значение то же |
| **Второй источник** | Тот же ID из другой системы | Сущности не сливаются | `COUNT = 2`, `PASS` |


## 4. Качество, повтор и публикация

**Проверки качества**

**Заполненность и уникальность ключей** (`schema.yml`):

| Модель | Колонка | Тесты |
|---|---|---|
| `dim_product` | `product_key` | `unique`, `not_null` |
| `dim_customer` | `customer_key` | `unique`, `not_null` |
| `dim_employee` | `employee_key` | `unique`, `not_null` |
| `fact_sale` | `sales_id` | `unique`, `not_null` |

**Связи факт → измерение** (`schema.yml`):

| Связь | Тест |
|---|---|
| `fact_sale.product_key` → `dim_product.product_key` | `relationships` |
| `fact_sale.customer_key` → `dim_customer.customer_key` | `relationships` |
| `fact_sale.employee_key` → `dim_employee.employee_key` | `relationships` |

**Допустимые значения** (`schema.yml`):

| Модель | Колонка | Значения |
|---|---|---|
| `dim_employee` | `gender` | `['M', 'F']` |

**Бизнес-правила** (`dbt/tests/`):

| Тест | Что проверяет |
|---|---|
| `assert_not_negative_revenue` | `revenue >= 0` |
| `assert_positive_quantity` | `quantity > 0` |
| `assert_correct_discount` | `0 <= discount <= 1` |
| `assert_revenue_counted_correctly` | `revenue = quantity * price * (1 - discount)` |
| `assert_sales_date_correct` | `sales_date` в срезе `[2018-03-01, 2018-03-08)` |

**Каждый бизнес-тест возвращает нарушившие строки.** 

Если 0 строк - тест проходит. Если есть строки - тест падает.

**Проверка пересечений (для SCD):** 

В основном пайплайне нет SCD, поэтому проверка не применяется. В синтетическом эксперименте (случай 2) использовался тест `assert_no_overlapping_intervals`.

В этом же тесте можно увидеть разницу между запуском с корректным и заранее испорченным входом.

Как можно видеть, DAG  падает на этапе тестирования, не пройдя тест на однозначность истории.

[!Experiment Overlap 3_1](images/experiment_overlap_3.png)

Ошибочная строка - одна из строк фикстуры overlap.csv.

На этапе dbt run витрина сохраняется как кандидат, витрина публикуется только после прохождения тестов (dbt test), таким образом кандидат и результат разделены.

**Два запуска процесса:**

[!Experiment Result 1](images/result_1.png)

[!Experiment Result 2](images/result_2.png)

Как можно видеть, результаты запусков идентичны, не считая времени публикации. Этот результат логичен, так как данные менялись между запусками. Таким образом, пайплайн идемпотентен.

**Параллельные запуски:**

В DAG-е установлено max_active_runs=1.

**Что это даёт:**

- В один момент времени может выполняться только один запуск DAG-а.
- Если запуск уже идёт — новый ждёт в очереди.
- Конфликтов между параллельными запусками не возникает.

**Уникальность ключа не доказывает полноту выгрузки:**

- Тест unique на sales_id гарантирует, что нет дубликатов.
- Но он не гарантирует, что все продажи из источника попали в raw.
- Если из источника пропали данные — тест не упадёт, но витрина будет неполной.


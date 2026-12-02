# ДЗ 4. Аналитическая витрина в ClickHouse

## 1. Данные и воспроизводимость

### Контракт данных

**Предметная область.**

Розничная сеть (Grocery Sales), продажи товаров.

**Смысл строки**

Одна строка = одна транзакционная позиция продажи. Гранулярность — `sales_id`
(одна позиция одного заказа).

**Бизнес-ключ:**

`sales_id`. Уникален, не NULL.

**Часовой пояс:** 

Источник (Kaggle) не указывает TZ, поэтому временные данные
используются с точностью до даты (`sales_date DATE`), без времени.

**Единицы измерения:**

- `quantity` — штуки, целое > 0;
- `discount` — доля (0…1), `numeric(10,2)`;
- `price` — рубли за единицу, `numeric(10,2)`;
- `revenue = quantity * price * (1 - discount)` — рубли, `numeric`, ≥ 0.

**Правила для NULL:**

- в факте `fact_sale` NULL не допускаются ни в одной колонке;

- в измерении `dim_product` все колонки заполнены;

- NULL в источнике отсутствуют (проверено на срезе).

**Отмены:**

В датасете статуса отмены нет — это ограничение источника, отмены не
моделируются.

**Дубли:** 

В `fact_sale` дублей `sales_id` нет (проверено: `uniqExact(sales_id) = count()`).
В staging-слое ДЗ 2 предусмотрена дедупликация через `ROW_NUMBER() OVER (PARTITION BY "SalesID"
ORDER BY "SalesDate" DESC)`, на случай повторной доставки.

**Исправления:** 

Актуальной считается запись с наибольшим `sales_date`; в staging выбирается
`rn = 1`.

**Дефект источника:**

Колонка `TotalPrice` в `sales` содержит нули — не используется.
Выручка считается как `quantity * price * (1 - discount)`, где `price` берётся из `products`.


### Источник данных

- **Датасет:**

Grocery Sales Database (Kaggle).

- **Срез:**

1–7 марта 2018, `random_state=42`, 300 000 строк.

- **Скрипт среза:**

`slicing.py` (ДЗ 2).

В задании используется образ построенный в ДЗ №2 с расширенным срезом данных (300000 строк). Необходимо подготовить новый срез с помощью скрипта `slicing.py`,  внеся в него исправление:
20 строка кода  `slice_df = sales[mask].sample(n=2000, random_state=42).copy()` => `slice_df = sales[mask].sample(n=300000, random_state=42).copy()`
Далее необходимо заново повторить действия по подготовке данных и построения, проверки и публикации витрин с помощью dbt. Эти действия должны производиться на базе архива ДЗ №2.

- **MD5**:

9e8900e471d365367a72a7af9ea047fa

- **Загрузка в PostgreSQL:**

`scripts/load_raw.py` (ДЗ 2).

- **Звезда (ДЗ 2):**

  - `dbt_dev_candidate.fact_sale` — 300 000 строк, одна строка = одна позиция продажи,
    колонки: `sales_id, product_key, customer_key, employee_key, sales_date, quantity,
    discount, revenue`;

  - `dbt_dev_candidate.dim_product` — 452 строки, колонки: `product_key, product_id,
    product_name, price, class`.

**Воспроизводимость источника.**

Срез воспроизводится запуском `scripts/slicing.py`
с фиксированным `random_state=42`; MD5 результата совпадает с указанным. Данные
открытые (Kaggle), персональных данных нет.


### Окружение

**Docker.**

| Сервис | Образ | Порт | Ресурсы |
|---|---|---|---|
| PostgreSQL | `postgres:16.15-bookworm` | `127.0.0.1:5544` → `5432` | 2 CPU / 2 GB |
| ClickHouse | `clickhouse/clickhouse-server:24.3` | `127.0.0.1:8124` → `8123`, `9000` | 2 CPU / 2 GB |

**Параметры PostgreSQL:**

- `shared_preload_libraries=pg_stat_statements`

- `timezone=UTC`

- `max_parallel_workers_per_gather=2`

**Параметры ClickHouse:**

- `CLICKHOUSE_DB=dwh`, пользователь `hse2026`

- `max_threads=2` (задаётся при бенчмарке)

**Volumes:**

- PostgreSQL — external volume `hse-dwh-lt_postgres_data` (создан в ДЗ 2, содержит
  `raw.*` и `dbt_dev_candidate.*`);

- ClickHouse — собственный volume `clickhouse_data`.

PostgreSQL ДЗ 4 и проект `hse-dwh-lt` используют **один и тот же** external
volume. Перед запуском ДЗ 4 необходимо остановить `hse-dwh-lt`.


### Схема ClickHouse

Создаётся init-скриптом `init/clickhouse/01-schema.sql` при первом старте
(пустой volume `clickhouse_data`).

**Два варианта сортировки MergeTree (одинаковые данные):**

| Таблица | `ORDER BY` | Назначение |
|---|---|---|
| `raw.sales_a` | `(sales_date, sales_id)` | Широкий аналитический профиль (Q2) |
| `raw.sales_b` | `(customer_key, sales_date, sales_id)` | Выборочный профиль по клиенту (Q1) |

Обе таблицы:

- `ENGINE = MergeTree`

- `PARTITION BY toYYYYMM(sales_date)` — партиционирование по месяцу,
  даёт partition pruning для диапазонных фильтров по дате.

**Измерение:**

- `raw.dim_product` — `ENGINE = MergeTree`, `ORDER BY product_key`.

**Витрина:**

- `marts.mart_sales_by_class_day_raw` — `ENGINE = AggregatingMergeTree`,
  `ORDER BY (sales_date, class)`, гранулярность «день × класс товара»,
  метрики: `revenue Decimal(18,2)`, `quantity UInt64`,
  `sales_uniq AggregateFunction(uniqExact, UInt64)`;

- `marts.mv_sales_class_day` — инкрементальная MV из `raw.sales_a`,
  JOIN с `raw.dim_product` по `product_key`, GROUP BY `sales_date, class`;

- `marts.v_sales_class_day` — view для чтения витрины
  (`uniqExactMerge(sales_uniq)` → `sales_cnt`).


### Загрузка данных

**Источник для ClickHouse:**

`dbt_dev_candidate.fact_sale` и `dbt_dev_candidate.dim_product` из PostgreSQL (звезда, построенная в ДЗ 2).

**Скрипт загрузки:** `scripts/load_ch_from_pg.sh`.

Что делает:

1. `TRUNCATE` всех целевых таблиц ClickHouse (идемпотентность).

2. `INSERT INTO raw.sales_a SELECT ... FROM postgresql(...)` — 300 000 строк.

3. `INSERT INTO raw.sales_b SELECT ... FROM postgresql(...)` — тот же набор,
   другая физическая сортировка.

4. `INSERT INTO raw.dim_product SELECT ... FROM postgresql(...)` — 452 строки.

5. Выводит счётчики.

**Механика передачи:**

ClickHouse читает PostgreSQL через табличную функцию
`postgresql('postgres:5432', 'dwh', '<table>', '<user>', '<password>',
'<schema>')`. Оба сервиса находятся в одной Docker-сети Compose, имя хоста
`postgres` (имя сервиса), внутренний порт `5432`.

`queries/backfill_mart.sql`

Разовый `INSERT ... SELECT`, наполняющий витрину `marts.mart_sales_by_class_day_raw`
историческими данными из `raw.sales_a`.

### `scripts/verify.sh`

Скрипт проверки целостности данных и конфигурации после загрузки.
Запускается **после** `load_ch_from_pg.sh`. Результат пишется одновременно
в stdout и в файл `results/verification.txt`.

**Что проверяет:**

1. **Версии**

PostgreSQL(PG) и ClickHouse(CH).

2. **Счётчики строк:**

   - `dbt_dev_candidate.fact_sale` (PG) = `raw.sales_a` (CH) = `raw.sales_b` (CH) = 300 000;

   - `dbt_dev_candidate.dim_product` (PG) = `raw.dim_product` (CH) = 452.

3. **Уникальность бизнес-ключа `sales_id`:**

   - `count(DISTINCT sales_id) = count(*)` в PG;

   - `uniqExact(sales_id) = count()` в `raw.sales_a` и `raw.sales_b`.

4. **Orphaned FK:**

   - каждый `product_key` из `fact_sale` присутствует в `dim_product` — 0 сирот
     в PG и CH.

5. **Хеш всего набора** (все строки, все поля, отсортированные по `sales_id`):

   - PG: `md5(string_agg(...))`;

   - CH: `hex(MD5(arrayStringConcat(arraySort(groupArray(...)), ',')))`;

   - три хеша совпадают — доказывает, что набор идентичен во всех трёх таблицах.

6. **Конфигурация:**

   - индексы PG на `dbt_dev_candidate.fact_sale`;

   - `engine`, `sorting_key`, `partition_key` для `raw.sales_a` и `raw.sales_b`
     (подтверждает два варианта сортировки MergeTree и партиционирование).

7. **Счётчик витрины** `marts.mart_sales_by_class_day_raw`.


### Порядок запуска

```bash
# 1. поднять ДЗ 4
docker compose -f docker-compose.yml up -d

# 2. проверить, что init отработал
docker compose -f docker-compose.yml exec -T clickhouse \
  clickhouse-client --user hse2026 --password hse2026 \
  --query "SHOW TABLES FROM raw"

# 3. залить данные в ClickHouse
bash scripts/load_ch_from_pg.sh

# 4. проверить, что MV отработала
docker compose -f docker-compose.yml exec -T clickhouse \
  clickhouse-client --user hse2026 --password hse2026 \
  --query "SELECT count() FROM marts.mart_sales_by_class_day_raw"

# 5. если MV не увидела историю, запустить backfill
docker compose -f docker-compose.yml exec -T clickhouse \
  clickhouse-client --user hse2026 --password hse2026 --multiquery \
  < queries/backfill_mart.sql

# 6. проверить счётчики
docker compose -f docker-compose.yml exec -T clickhouse \
  clickhouse-client --user hse2026 --password hse2026 \
  --query "SELECT count() FROM raw.sales_a"

# 7. проверить целостность
bash scripts/verify.sh
cat results/verification.txt
```

## 2. Схема и инкрементальная витрина

### Два варианта сортировки MergeTree

На одних и тех же данных (`fact_sale`, 300 000 строк) созданы две таблицы
с разным `ORDER BY`:

| Таблица | `ORDER BY` | Профиль запросов |
|---|---|---|
| `raw.sales_a` | `(sales_date, sales_id)` | Широкий аналитический: `WHERE sales_date BETWEEN ...` + `GROUP BY sales_date, class` |
| `raw.sales_b` | `(customer_key, sales_date, sales_id)` | Выборочный: `WHERE customer_key = 61234` |

Обе таблицы: `ENGINE = MergeTree`, `PARTITION BY toYYYYMM(sales_date)`.

**Обоснование ключей.**

- `sales_a` сортирует по дате (узкое место широкого запроса Q2)
  (`GROUP BY sales_date, class`) решается чтением одной партиции по порядку;
  гранулы, соответствующие нужному дню, лежат непрерывно.

- `sales_b` сортирует по клиенту (выборочный запрос Q1)
  (`WHERE customer_key = 61234`) читает один непрерывный гранул без сканирования
  всей таблицы.

**Обоснование партиционирования.**

`PARTITION BY toYYYYMM(sales_date)` в обеих таблицах — даёт partition pruning
для диапазонных фильтров по дате. Партиционирование одинаковое в `sales_a`
и `sales_b`, чтобы сравнение было честным: различия в производительности
объясняются только `ORDER BY`, а не разной организацией партиций.

Цена партиционирования — дополнительные merge при вставке; для 300000 строк
и одной партиции (март 2018) накладные расходы минимальны.

Артефакты: `sql/check_sorting.sql` (схема таблиц),
`sql/check_counts.sql` (одинаковый набор).


### Витрина и incremental MV

| Параметр | Значение |
|---|---|
| Гранулярность | `(sales_date, class)` — одна строка на день × класс товара |
| Целевая таблица | `marts.mart_sales_by_class_day_raw` |
| Движок | `AggregatingMergeTree` |
| Ключ сортировки | `(sales_date, class)` |
| Метрики | `revenue SimpleAggregateFunction(sum, Decimal(18,2))`, `quantity SimpleAggregateFunction(sum, UInt64)`, `sales_uniq AggregateFunction(uniqExact, UInt64)` |
| MV | `marts.mv_sales_class_day` |
| View для чтения | `marts.v_sales_class_day` |


**DDL витрины:**

```sql
CREATE TABLE IF NOT EXISTS marts.mart_sales_by_class_day_raw (
    sales_date Date,
    class      String,
    revenue    SimpleAggregateFunction(sum, Decimal(18,4)),
    quantity   SimpleAggregateFunction(sum, UInt64),
    sales_uniq AggregateFunction(uniqExact, UInt64)
)
ENGINE = AggregatingMergeTree
ORDER BY (sales_date, class);
```

**MV:**

```sql
CREATE MATERIALIZED VIEW IF NOT EXISTS marts.mv_sales_class_day
TO marts.mart_sales_by_class_day_raw AS
SELECT
    s.sales_date AS sales_date,
    p.class      AS class,
    sum(s.revenue)  AS revenue,
    sum(s.quantity) AS quantity,
    uniqExactState(s.sales_id) AS sales_uniq
FROM raw.sales_a AS s
JOIN raw.dim_product AS p USING (product_key)
GROUP BY s.sales_date, p.class;
```
Можно увидеть описание таблиц в скрипте для инициализации `init/clickhouse/01-schema.sql`

**Почему `AggregatingMergeTree`, а не `SummingMergeTree`.**

`sales_uniq` — это не число, а состояние агрегатной функции
`AggregateFunction(uniqExact, UInt64)`. Оно не суммируется, а объединяется
через `uniqExactMerge`. `SummingMergeTree` суммирует только числовые колонки (`Decimal`, `UInt64` и т.п.), а колонки типа `AggregateFunction(uniqExact, UInt64)` не трогает — при merge остаётся значение из одной из строк, что даёт неверный `sales_cnt`. AggregatingMergeTree объединяет состояния через `uniqExactMerge` корректно.

**Почему `SimpleAggregateFunction(sum, ...)`.**
`AggregatingMergeTree` сам по себе не суммирует обычные колонки — при merge остаётся значение из одной строки, часть данных теряется. `SimpleAggregateFunction(sum, Decimal(18,2))` говорит движку: при merge складывать значения. Это критично: без этого `revenue` и `quantity` после merge терялись бы.

**Почему `uniqExactState`, а не `count(DISTINCT sales_id)`.**

`count(DISTINCT ...)` нельзя суммировать между пачками: при объединении
агрегатов получилось бы неверное значение. `uniqExactState` даёт state,
который корректно объединяется через `uniqExactMerge` — это ровно то, что
требуется при объединении агрегатов нескольких пачек.

**View для чтения:**

```sql
CREATE VIEW IF NOT EXISTS marts.v_sales_class_day AS
SELECT
    sales_date,
    class,
    sum(revenue)  AS revenue,
    sum(quantity) AS quantity,
    uniqExactMerge(sales_uniq) AS sales_cnt
FROM marts.mart_sales_by_class_day_raw
GROUP BY sales_date, class;
```

Можно увидеть описание таблицы в скрипте для инициализации `init/clickhouse/01-schema.sql`

Артефакты: `sql/check_mart_structure.sql` (структура),
`sql/check_mart_count.sql` (счётчик).


**Работа с историческими данными**

**Проблема.**

ClickHouse MV реагирует только на вставки, сделанные после
её создания. Уже существующие строки в `raw.sales_a` MV не видит.

**Два сценария.**

- MV создана до загрузки `raw.sales_a` → история обрабатывается
  автоматически, витрина наполняется.
- MV создана после загрузки (или пересоздана) → витрина пустая,
  нужен разовый backfill.

**Backfill.**

`queries/backfill_mart.sql`

Backfill также используется как **эталон** для сверки витрины, наполненной
через MV, с прямым расчётом из `raw.sales_a`.

Артефакты: `queries/backfill_mart.sql`.


### Корректность витрины

**На истории**

Витрина сравнивается с прямым расчётом из `raw.sales_a`
по всем группам и всем метрикам:

- `sql/mart_vs_source.sql` → `results/mart.tsv`;
- `sql/source_vs_mart.sql` → `results/source.tsv`;
- `diff results/source.tsv results/mart.tsv`.

Сравнение идёт не по числу строк, а по каждой группе `(sales_date, class)`
и каждой метрике (`revenue`, `quantity`, `sales_cnt`).

`scripts/check_mart.sh` первым шагом выполняет
`OPTIMIZE TABLE marts.mart_sales_by_class_day_raw FINAL` — принудительно
сливает все части с одинаковым ключом `(sales_date, class)` в одну. Это
воспроизводит момент merge, когда `SimpleAggregateFunction(sum, ...)`
должен сложить значения. Сверка с прямым расчётом идёт
после merge — `diff` пуст, значит, значения не потерялись.

Скрипт `scripts/check_mart.sh` выполняет следующие проверки:

0. Выполняет `OPTIMIZE TABLE marts.mart_sales_by_class_day_raw FINAL` —
   принудительный merge витрины.
1. Запускает `sql/check_sorting.sql`, который демонстрирует два варианта сортировки MergeTree.
2. Запускает `sql/check_counts.sql`, который демонстрирует, что набор данных для обеих сортировок одинаковый.
3. Запускает `sql/check_mart_structure.sql`, который описывает структуру витрины с incremental MV.
4. Запускает `sql/check_mart_count.sql`, который демонстрирует размер витрины.
5. Сравнивает витрину с прямым расчетом `raw.sales_a` с помощью скриптов `sql/mart_vs_source.sql`, `sql/source_vs_mart.sql`, результаты этих запросов сохраняются в `results/mart.tsv`, `results/source.tsv` и сравниваются с помощью `diff results/source.tsv results/mart.tsv`.

Вывод скрипта можно увидеть на скриншоте:

[!Check mart](images/check_mart.png)


**После новой пачки**

`sql/insert_batch1.sql` вставляет первую пачку в `raw.sales_a`.
MV `mv_sales_class_day` автоматически обновляет витрину. Проверка —
`sql/check_mart_after_batches.sql`.

Пачки используют product_key, которые существуют в raw.dim_product (проверено SELECT product_key FROM raw.dim_product WHERE product_key IN (1, 2)). Иначе MV не найдёт class и пачка не попадёт в витрину.

**Объединение агрегатов нескольких пачек**

`sql/insert_batch2.sql` вставляет вторую пачку. Каждая вставка
создаёт отдельные строки в `AggregatingMergeTree` (по одной на
`(sales_date, class)`), а `sum` и `uniqExactMerge` корректно их объединяют.

**Почему это корректно.** 

`sales_cnt` хранится как state `uniqExact`;
при объединении двух пачек с непересекающимися `sales_id` значения
складываются корректно. Если бы `sales_cnt` хранился как обычное число,
он бы суммировался наивно и давал бы неверный результат при пересечении
`sales_id` между пачками.

**Средняя метрика**

В витрине средних метрик нет. Если бы были, они считались бы на чтении
как `sum(x) / sum(n)`, а не усреднялись между пачками. Проверка —
`sql/check_avg_metric.sql`.

Оба значения совпадают — средняя метрика соответствует исходным данным.

Артефакты: `sql/insert_batch1.sql`, `sql/check_mart_after_batches.sql`, `sql/insert_batch2.sql`, `sql/check_avg_metric.sql`, `scripts/run_batches.sh`.


**Влияние повторной доставки и ограничения**

**Повторная доставка**

`sql/insert_duplicate.sql` вставляет `sales_id = 99999991` повторно.
Проверка — `sql/check_mart_after_batches.sql`.

**Результат:**

- `revenue` увеличивается на 500 — дубль учтён как ещё одна продажа;
- `quantity` увеличивается на 5;
- `sales_cnt` не увеличивается — `uniqExactMerge` считает
  `sales_id = 99999991` один раз.

**Ограничения выбранного решения**

1. MV не дедуплицирует. Реагирует на каждую вставку. При повторной
   доставке `sales_id` суммируемые метрики (`revenue`, `quantity`)
   удваиваются. MV не проверяет бизнес-ключ.

2. MV реагирует только на новые вставки. История, загруженная до
   создания MV, не обрабатывается — нужен разовый backfill
   (`queries/backfill_mart.sql`).

3. `AggregatingMergeTree` требует `uniqExactMerge` при чтении.

4. `count(DISTINCT)` нельзя использовать в MV напрямую. Только
   `uniqExactState`; иначе агрегаты не будут корректно объединяться между
   пачками.

5. Средние метрики нельзя хранить как агрегат — их надо считать
   `sum(x) / sum(n)` на чтении, иначе при объединении пачек получится
   среднее средних, а не среднее по данным.

6. Решение для дедупликации. Если повторная доставка возможна,
   до MV нужно либо использовать `ReplacingMergeTree` по `sales_id`,
   либо дедуплицировать в staging-слое ( `ROW_NUMBER() OVER (PARTITION BY
   sales_id ORDER BY updated_at DESC)` в `stg_sales`).

Артефакты: `sql/insert_duplicate.sql`, `sql/check_mart_after_batches.sql`.

Скрипт `scripts/run_batches.sh` запускает `sql/insert_batch1.sql`, `sql/check_mart_after_batches.sql`, `sql/insert_batch2.sql`, `sql/insert_duplicate.sql`,  `sql/check_mart_after_batches.sql`, `sql/check_avg_metric.sql` последовательно.

Вывод скрипта можно увидеть на скриншоте:

[!Run batches](images/run_batches.png)


**Проверка после пачек и merge.** 

После `scripts/run_batches.sh` повторно запускается `scripts/check_mart.sh`: он выполняет
`OPTIMIZE TABLE marts.mart_sales_by_class_day_raw FINAL` — принудительно
сливает все части, включая пачки и дубль, — и сверяет витрину с прямым
расчётом из `raw.sales_a`.
`diff` пуст — значит, `SimpleAggregateFunction(sum, ...)` корректно
складывает значения и после поступления новых пачек, и после merge.
Это доказывает, что данные не теряются при слиянии частей.

Вывод скрипта `scripts/check_mart.sh` можно увидеть на скриншоте:

[!Check mart after](images/check_mart_after.png)



### Порядок выполнения

```bash
# 1. backfill истории (если витрина пуста)
docker compose -f docker-compose.hw4.yml exec -T clickhouse \
  clickhouse-client --user hse2026 --password hse2026 --multiquery \
  < queries/backfill_mart.sql

# 2. проверка корректности на истории
bash scripts/check_mart.sh

# 3. пачки + дубль + средняя метрика
bash scripts/run_batches.sh

# 4. проверка после пачек и merge
bash scripts/check_mart.sh
```


## 3. Корректность и измерения

### Профили запросов

Исследуются два профиля:

- **Q1 — выборочный (узкий).** 

Один клиент, один день: `WHERE customer_key = 61234 AND sales_date = '2018-03-01'`. Читает мало строк, проверяет точечный доступ.

- **Q2 — широкий аналитический.**

Все дни 1–7 марта 2018, все классы: `WHERE sales_date >= '2018-03-01' AND sales_date < '2018-03-08'`. Читает всю таблицу, агрегирует по `(sales_date, class)`.

Артефакты: `sql/q1_*.sql`, `sql/q2_*.sql`.

**Сопоставляемые варианты**

Три системы на одних данных:

| Система | Источник | Сортировка |
|---|---|---|
| **PG** | `dbt_dev_candidate.fact_sale` + `dim_product` | индексы B-tree |
| **CH A** | `raw.sales_a` + `dim_product` | `ORDER BY (sales_date, sales_id)` |
| **CH B** | `raw.sales_b` + `dim_product` | `ORDER BY (customer_key, sales_date, sales_id)` |

Гипотезы:

| Запрос | Ожидание |
|---|---|
| Q1 | CH B быстрее CH A (данные клиента непрерывны) |
| Q2 | CH A быстрее CH B (данные дня непрерывны) |
| Q1 | PG сопоставим с CH (индекс `customer_key, sales_date`) |
| Q2 | PG медленнее CH (нет покрывающего индекса под агрегат) |

**Совпадение результатов**

`scripts/check_equality.sh` сравнивает Q1 и Q2 между PG, CH A и CH B
по всем группам, ключам и метрикам:

- ключи `(sales_date, class)` — точное совпадение;

- `sales_cnt` (`count(DISTINCT sales_id)` в PG, `uniqExact(sales_id)` в CH) — точное;

- `revenue` и `quantity` — точное совпадение.

`revenue` в PG — `numeric` без фиксированного scale, в CH — `Decimal(18,4)`,
загружается через `toDecimal64(revenue, 4)` без округления. Запросы
округляют каждое значение до 2 знаков до суммирования:
PG — `sum(round(revenue::numeric, 2))`, CH — `sum(round(revenue, 2))`.
Формат вывода приведён к 2 знакам: PG — `::text` (numeric scale 2),
CH — `toDecimalString(..., 2)`. `check_equality.sh` сравнивает через
`diff` — строгое равенство по всем группам, ключам и метрикам.
Допуск не используется.

Артефакты: `results/q1_*.tsv`, `results/q2_*.tsv`.

### Условия сравнения

**Индексы PostgreSQL.**

Под Q1 и Q2 созданы:

```sql
CREATE INDEX idx_fact_sale_customer_date
    ON dbt_dev_candidate.fact_sale (customer_key, sales_date);
CREATE INDEX idx_fact_sale_date
    ON dbt_dev_candidate.fact_sale (sales_date);
CREATE INDEX idx_dim_product_key
    ON dbt_dev_candidate.dim_product (product_key);
```

Артефакты: `sql/create_indices.sql`.

**Статистика.** 

`ANALYZE dbt_dev_candidate.fact_sale; ANALYZE dbt_dev_candidate.dim_product;` выполнен после загрузки. `last_analyze`
не NULL (проверено `pg_stat_user_tables`).

**Оптимизации PG**

Не отключались: JIT, parallel workers, hash join —
доступны. Ничего не подкручивалось, чтобы «помочь» PG или «помешать» ему.

**Индексы ClickHouse.**

Классических индексов нет; роль «индекса» играет
`ORDER BY` в MergeTree. Для Q1 используется `sales_b`
(`ORDER BY customer_key, sales_date, sales_id`), для Q2 — `sales_a`
(`ORDER BY sales_date, sales_id`). Дополнительные data skipping indices
не создавались.

### Методика измерений

- **Прогрев:** 1 прогон каждого запроса на каждой системе, без учёта.

- **Измерения:** 5 прогонов на каждый вариант.

- **Сохранение:** все времена, медиана, min, max, планы,
  `read_rows`/`read_bytes` (для CH), `shared hit/read` (для PG).

**Скрипты:**

- `scripts/bench.sh` — прогрев + 5 прогонов + планы;

- `scripts/summarize.sh` — медиана, min, max.

**Артефакты:**

- `results/measurements.csv` — все 30 прогонов (2 профиля × 3 системы × 5);
- `results/summary.csv` — медиана/min/max по `(profile, system)`;
- `results/plans/*.txt` — планы запросов.

### Измерители и их различия

| Система | Измеритель | Что даёт |
|---|---|---|
| PG | `EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)` | `Execution Time`, `shared hit/read`, план |
| CH | `system.query_log` | `query_duration_ms`, `read_rows`, `read_bytes`, `memory_usage` |

**Различия:**

- PG `Execution Time` — только выполнение, без парсинга и планирования;
- CH `query_duration_ms` — всё время от приёма до завершения;
- прямое сравнение абсолютных значений некорректно;
- сравнение — относительное: между системами и профилями в пределах
  одной методики.

**Зафиксированные параметры**

| Параметр | Значение |
|---|---|
| Версия PostgreSQL | 16.15 |
| Версия ClickHouse | 24.3.18 |
| Кэш CH | `use_query_cache=0`, `use_uncompressed_cache=0` |
| Кэш PG | `shared_buffers` прогрет, `DISCARD ALL` не выполнялся |
| Параллелизм PG | `max_parallel_workers_per_gather=2` |
| Параллелизм CH | `max_threads=2` |
| Сортировка CH | `sales_a` — `(sales_date, sales_id)`; `sales_b` — `(customer_key, sales_date, sales_id)` |
| Индексы PG | `idx_fact_sale_customer_date`, `idx_fact_sale_date`, `idx_dim_product_key` |
| Фоновые работы | merge в CH и autovacuum в PG не останавливались |

### Порядок выполнения

```bash
# 1. создать индексы PG
docker compose -f docker-compose.yml exec -T postgres \
  psql -U hse2026 -d dwh -v ON_ERROR_STOP=1 < sql/create_indices.sql

# 2. проверить, что результаты Q1/Q2 совпадают
bash scripts/check_equality.sh

# 3. прогрев + 5 измерений + планы
bash scripts/bench.sh

# 4. сводка: медиана, min, max
bash scripts/summarize.sh
cat results/summary.csv
```

Результаты измерений в `results/summary.csv`.

Ниже приведены скриншоты запуска скриптов `scripts/check_equality.sh`, `scripts/bench.sh`, `scripts/summarize.sh`:

[!Check equality](images/check_equality.png)

[!Bench](images/bench.png)

[!Summarize](images/summarize.png)

**Сводка**

| Профиль | Система | n | Медиана, мс | Min, мс | Max, мс |
|---|---|---|---|---|---|
| Q1 (узкий) | PG | 5 | 0.31 | 0.295 | 0.468 |
| Q1 | CH `sales_a` | 5 | 13 | 11 | 17 |
| Q1 | CH `sales_b` | 5 | 8 | 7 | 9 |
| Q2 (широкий) | PG | 5 | 1152 | 1003 | 1669 |
| Q2 | CH `sales_a` | 5 | 67 | 54 | 99 |
| Q2 | CH `sales_b` | 5 | 62 | 54 | 82 |

# Выводы по результатам измерений

**Q1 (выборочный по клиенту).**

PG оказался в 25–40 раз быстрее ClickHouse: медиана 0.31 мс против 13 мс (`sales_a`) и 8 мс (`sales_b`). Это ожидаемо: у PG есть B-tree индекс `idx_fact_sale_customer_date (customer_key, sales_date)`, и запрос читает буквально несколько страниц. ClickHouse на такой узкий запрос тратит время на запуск запроса (планирование, инициализация конвейера, чтение гранул), и накладные расходы доминируют над полезной работой.

Внутри ClickHouse гипотеза подтвердилась: `sales_b` (медиана 8 мс) быстрее `sales_a` (13 мс), потому что `ORDER BY (customer_key, sales_date, sales_id)` позволяет прочитать один непрерывный гранул вместо сканирования гранул по всей партиции. Разница ~1.6×.

**Q2 (широкий аналитический).**

ClickHouse в 17–19 раз быстрее PG: медиана 62–67 мс против 1152 мс. Здесь PG вынужден делать hash join 300k строк с `dim_product` и hash aggregate. ClickHouse читает колонки, применяет partition pruning по `sales_date` и агрегирует векторно.

Внутри ClickHouse гипотеза не подтвердилась: `sales_a` и `sales_b` почти равны (67 и 62 мс, min у обоих 54 мс). Причина: на 300k строк и одну партицию (март 2018) оба варианта читают одну и ту же партицию целиком; разница в `ORDER BY` не даёт выигрыша, потому что запрос всё равно сканирует все гранулы партиции. Партиционирование по месяцу здесь важнее сортировки внутри партиции.

## Анализ планов

### PostgreSQL

**Q1 (выборочный, `customer_key = 61234`)**

```
Nested Loop
  Index Scan using idx_fact_sale_customer_date on fact_sale  (rows=5, Buffers: shared hit=7)
  Index Scan using idx_dim_product_key on dim_product        (rows=1, loops=5, hit=15)
GroupAggregate → Incremental Sort → Sort
Execution Time: 0.508 ms, Buffers: shared hit=31
```

Запрос использует оба индекса: `idx_fact_sale_customer_date` (композитный `customer_key, sales_date`) для фильтра и `idx_dim_product_key` для JOIN. Читается 5 строк из `fact_sale` и 5 строк из `dim_product` — ровно столько, сколько у клиента продаж за день. `Buffers: shared hit=31` — всё в кэше, диск не читается. `Incremental Sort` использует то, что `sales_date` уже отсортирован индексом — сортировка дешёвая.

**Вывод.**

PG идеально подходит для узких запросов: индекс даёт точечный доступ, объём работы — единицы страниц. Отсюда медиана 0.31 мс.

**Q2 (широкий, все дни 1–7 марта)**

```
Hash Join  (hash cond: s.product_key = p.product_key)
  Seq Scan on fact_sale s   (rows=300000, hit=3136)
  Hash on dim_product p     (rows=452, 30kB)
Sort  (external merge, Disk: 12728kB, temp read=1591 written=1597)
GroupAggregate
Execution Time: 1334 ms, Buffers: shared hit=3153, temp read/written ~1600
```

Индексы не применяются — запрос широкий, PG выбирает `Seq Scan` по `fact_sale` (300 000 строк) и `Hash Join` с `dim_product`. Затем сортировка выливается на диск (`external merge`, 12.7 МБ temp) — потому что `GroupAggregate` требует отсортированный вход, а 300k строк не влезают в `work_mem`. 

**Вывод.**

PG упирается в JOIN + сортировку 300k строк. Основное время — `Sort` (1190 из 1334 мс). Это объясняет медиану 1152 мс и разброс (1003–1669 мс — зависит от дискового кэша).

### ClickHouse

**Q1 A (`sales_a`, `ORDER BY (sales_date, sales_id)`)**

```
ReadFromMergeTree (raw.sales_a)
  PrimaryKey: Condition: true, Granules: 37/37
ReadFromMergeTree (raw.dim_product)
  PrimaryKey: Condition: true, Granules: 1/1
```

Primary key не помогает — `Condition: true`, читаются все 37 гранул партиции. Потому что `sales_a` отсортирован по `sales_date, sales_id`, а фильтр — по `customer_key`. ClickHouse не может пропустить гранулы.

**Вывод.**

Читается вся партиция, хотя нужны 5 строк. Отсюда медиана 13 мс — накладные расходы на чтение гранул и инициализацию конвейера.

**Q1 B (`sales_b`, `ORDER BY (customer_key, sales_date, sales_id)`)**

```
ReadFromMergeTree (raw.sales_b)
  PrimaryKey: Keys: customer_key
              Condition: (customer_key in [61234, 61234])
              Granules: 1/37
```

Primary key работает: `customer_key in [61234, 61234]`, читается 1 гранул из 37. Это и даёт выигрыш — медиана 8 мс вместо 13 мс.

**Вывод.**

Гипотеза подтвердилась: сортировка по клиенту даёт точечный доступ в CH для узких запросов.

**Q2 A и Q2 B (широкий, все дни 1–7 марта)**

```
ReadFromMergeTree (raw.sales_a / raw.sales_b)
  PrimaryKey: Condition: true, Granules: 37/37
ReadFromMergeTree (raw.dim_product)
  PrimaryKey: Condition: true, Granules: 1/1
```

В обоих случаях primary key не помогает — `Condition: true`, читаются все 37 гранул. Потому что фильтр по `sales_date` покрывает всю партицию (март 2018), а `sales_b` отсортирован по `customer_key`, который в фильтре не участвует.

**Вывод.**

Планы `sales_a` и `sales_b` для Q2 идентичны — обе читают одну партицию целиком. Отсюда почти равные медианы (67 и 62 мс). Гипотеза «`sales_a` быстрее `sales_b` на Q2» не подтвердилась: на одной партиции и 300k строк разница в `ORDER BY` не даёт выигрыша. Партиционирование по месяцу здесь важнее сортировки внутри партиции.

## MPP-распределение: влияние на JOIN и перекос нагрузки

Развёртывание MPP-кластера не требуется; рассмотрено, как выбор ключа
шардирования повлиял бы на JOIN и где возник бы перекос.

**JOIN с измерениями**

`dim_product` (452 строки), `dim_customer` (~2000), `dim_employee` (23) —
маленькие, поэтому в MPP они broadcast на все шарды. JOIN
`fact_sale × dim_product` выполняется локально на каждом шарде,
без shuffle. Это устраняет сетевые затраты на JOIN, хотя и не устраняет
перекос распределения самого факта.

**Варианты ключа шардирования `fact_sale`**

| Ключ | Q1 (по клиенту) | Q2 (по дате × классу) | Перекос |
|---|---|---|---|
| `sales_id` | scatter-gather | shuffle + перекос | на популярных классах |
| `customer_key` | локально, идеально | shuffle + перекос | на крупных клиентах |
| `sales_date` | scatter-gather | локально, идеально | на датах с пиком |
| `class` | shuffle | shuffle | сильный (низкая кардинальность) |

Перекос возникает при shuffle по ключу `GROUP BY`: классы `Medium` и
`Low` содержат на ~8% больше продаж, чем `High`, поэтому шард, получивший
больше строк `Medium`, работает дольше.

Шардирование по `class` даёт низкую кардинальность ключа — всего
3 значения (`High`, `Medium`, `Low`). При N шардах распределение
определяется хешем `class`: часть шардов получит `High` + `Medium`,
часть — `Low`.

**Оптимальный выбор для нагрузки Q1 + Q2**

Шардировать `fact_sale` по `sales_date`:

- Q2 (основной сценарий MPP) выполняется локально без shuffle;

- Q1 становится scatter-gather, но результат маленький — это дёшево;

- внутри шарда — партиционирование по месяцу, `ORDER BY (sales_date, sales_id)`;

- `dim_product` — broadcast.

**Цена.**

Q1 scatter-gather; при нескольких шардах результат собирается на координаторе.

**Альтернатива.**

`customer_key` — если Q1 критичен (real-time клиентские запросы); тогда Q2 дороже.

**Гибрид.**

Шардировать по `sales_date`, но внутри шарда сортировать по `customer_key` — локальный Q2 + primary key pruning для Q1. Цена — усложнение и дублирование сортировок.

**Партиционирование внутри шарда.** 

`sales_a`/`sales_b` партиционированы по `toYYYYMM(sales_date)`. На срезе 1–7 марта 2018 все данные лежат в одной партиции, и фильтр по дате покрывает всю партицию. Читаются все гранулы, partition pruning не даёт выигрыша на этом срезе. Выигрыш от pruning появился бы при нескольких
месяцах данных и фильтре по одному из них. На нашем срезе pruning не доказывает выигрыш — нечего отсекать.
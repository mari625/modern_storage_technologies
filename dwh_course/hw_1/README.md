# ДЗ 1. Wikimedia Pageviews в Lakehouse

Пайплайн: получение API → сохранение сырых JSON → сборка CSV → S3 → Parquet → Iceberg → SQL в Spark и Trino.
Исследовательский вопрос и выводы — в [report.md](report.md). Описание полей и правил приёмки — в [schema.md](schema.md).

## Состав

```text
student-korneva-hw01/
├── README.md             текущий файл
├── report.md             источник, измерения, выводы по исследованию
├── schema.md             поля, типы, смысл, правила приёмки (DQ)
├── 01_fetch_source.py    скачивание 120 сырых JSON и сохранение локально
├── 02_prepare_csv.py     сборка табличного CSV из сохраненных JSON
├── 03_upload_csv.py      загрузка подготовленного CSV в S3 (raw)
├── 04_pipeline.py        DQ-проверки, Parquet, замеры CSV vs Parquet
├── 05_iceberg.py         создание Iceberg-таблицы и две записи (порции)
├── queries.sql           проверочные, аналитический и федеративный SQL
└── evidence/
    ├── compose-ps.txt
    ├── object-listing.txt
    ├── spark-result.txt
    └── trino-result.txt
```

## Инструкция по воспроизведению

Все команды выполняются из каталога `infra/` развернутого стенда.

**Шаг 1. Получение оригинальных JSON и сборка табличного CSV:**
```bash
docker compose exec spark python3 /scripts/01_fetch_source.py

docker compose exec spark python3 /scripts/02_prepare_csv.py
```

**Шаг 2. Загрузка CSV в объектное хранилище S3 (MinIO):**
```bash
docker compose exec spark spark-submit /scripts/03_upload_csv.py
```

**Шаг 3. Очистка данных, DQ-проверки и запись Parquet:**
```bash
docker compose exec spark spark-submit /scripts/04_pipeline.py
```

**Шаг 4. Создание Iceberg-таблицы и две записи:**
```bash
docker compose exec spark spark-submit /scripts/05_iceberg.py
```

**Шаг 5. Выполнение SQL в Trino (сверка и федеративный JOIN):**
```bash
docker compose exec -T trino trino < trino/scripts/queries.sql
```

## Назначение слоев и архитектурные ограничения

*   **Слой `raw` (S3 + локальные JSON):** Оригинальные ответы API сохраняются как есть (в `01_fetch_api.py`), чтобы можно было повторить сборку CSV без повторных запросов к серверу. Это гарантирует воспроизводимость.
*   **Слой `datalake` (Parquet):** Используется колоночный формат для оптимизации чтения (column pruning). Партиционирование по датам ускоряет фильтрацию временных рядов.
*   **Слой `lakehouse` (Iceberg):** Добавляет ACID-транзакции, скрытое партиционирование (`months(date)`) и возможность time travel (история snapshots). Iceberg позволяет Spark и Trino видеть одну и ту же таблицу с одинаковыми типами данных.
*   **Федеративный JOIN (Trino):** Позволяет объединить тяжелую Iceberg-таблицу с легким справочником календаря, который хранится в оперативной памяти (`memory`), не копируя данные между движками.
*   **Ограничения решения:**
    *   Данные API ограничены топ-1000 статей в день. Отсутствие статьи в этом списке не означает, что у нее 0 просмотров - это значит, что она не попала в топ.
    *   Локальный стенд не предназначен для обработки больших объемов данных, а `memory`-каталог Trino не переживает перезапуск контейнера (справочник нужно создавать заново через `queries.sql`).
    *   В источнике нет персональных данных, только агрегированные счетчики, поэтому DQ-проверки нацелены на целостность временных меток и неотрицательность просмотров.
# README.md

## Домашнее задание 7. Spark ALS на MovieLens 20M

Проект реализует полный пайплайн рекомендаций на MovieLens 20M:
1. Временное разбиение 70/15/15 внутри пользователя (сортировка по `timestamp`, `movieId`) с автопроверками инвариантов и cold-start.
2. Настройку Spark ALS на проверочной части (сетка `rank × regParam × maxIter`, фиксированный `seed`, явные рейтинги).
3. Построение корректных первых 10 рекомендаций (избыточный список → исключение просмотренного → стабильная сортировка → `rank <= 10`), сохранение `top10.parquet` и тесты.
4. Расчёт метрик на тестовой части (RMSE, MAE, доля отброшенных строк, P@10, R@10, MAP@10, покрытия пользователей/списков/каталога).
5. Базовый метод популярности (только по `train`), резервную стратегию для холодного старта, сравнение ALS / популярности / ALS+fallback.
6. Выводы и границы применимости.



## Структура проекта

```text
hw_7/
├── Dockerfile
├── docker-compose.yml
├── requirements.txt
├── README.md
├── configs/
│   ├── config.yaml
│   └── als_plan.yaml
├── src/
│   ├── download_data.sh
│   ├── prepare.py
│   ├── train_als.py
│   ├── als_utils.py
│   ├── recommend.py
│   ├── compare_top10.py
│   ├── evaluate.py
│   └── example_user.py
├── tests/
│   ├── test_invariants.py
│   └── test_recommend.py
├── data/          
└── results/
    └── smoke/
```


## Требования к окружению

- Docker + Docker Compose.
- Выделенная память Docker VM: **не менее 7.25 GiB** (рекомендуется 8–10 GiB, если доступно).
- CPU: 4.
- Java 17 (устанавливается в образе).
- Python 3.11 (в образе).
- Зависимости: `pyspark==3.5.1`, `pandas`, `pyarrow`, `numpy`, `pytest`, `pyyaml` (см. `requirements.txt`).

В `docker-compose.yml` заданы:
- `SPARK_DRIVER_MEMORY=3g`
- `PYSPARK_SUBMIT_ARGS="--driver-memory 3g pyspark-shell"`
- `SPARK_MASTER="local[2]"`
- `mem_limit: 6g`, `memswap_limit: 8g`

Это подобрано под 7.25 GiB VM; при большем объёме памяти можно поднять до `4–5g` heap и `local[3–4]`.


## Одна последовательность команд (от загрузки до итоговых таблиц)

```bash
# 0. на хосте: подготовить каталоги
mkdir -p data results work configs src tests

# 1. скачать MovieLens 20M (сохраняются ratings.csv, README, LICENSE)
chmod +x src/download_data.sh
bash src/download_data.sh

# 2. собрать образ
docker compose build

# 3. подготовка: временное разбиение 70/15/15 (smoke = 1M строк)
docker compose run --rm hw07 bash -lc '
  export PYTHONPATH=/app/src &&
  export SPARK_DRIVER_MEMORY=3g &&
  export PYSPARK_SUBMIT_ARGS="--driver-memory 3g pyspark-shell" &&
  export SPARK_MASTER="local[2]" &&
  python src/prepare.py --config configs/config.yaml \
    --ratings data/ml-20m/ratings.csv \
    --out_dir results/smoke --work_dir work_smoke \
    --buckets 4 --limit 1000000 &&
  pytest tests/test_invariants.py -v &&
  python -m json.tool results/smoke/split_stats.json
'

# 4. настройка ALS (сетка 12 запусков на valid) и выбор конфигурации
docker compose run --rm hw07 bash -lc '
  export PYTHONPATH=/app/src &&
  export SPARK_DRIVER_MEMORY=3g &&
  export PYSPARK_SUBMIT_ARGS="--driver-memory 3g pyspark-shell" &&
  export SPARK_MASTER="local[2]" &&
  python src/train_als.py --plan configs/als_plan.yaml \
    --out_dir results/smoke \
    --train results/smoke/train.parquet \
    --valid results/smoke/valid.parquet \
    2>&1 | tee results/smoke/train_als.log
'

# 5. top10 для лучшей конфигурации (батчами, чтобы не было OOM)
docker compose run --rm hw07 bash -lc '
  export PYTHONPATH=/app/src &&
  export SPARK_DRIVER_MEMORY=3g &&
  export PYSPARK_SUBMIT_ARGS="--driver-memory 3g pyspark-shell" &&
  export SPARK_MASTER="local[2]" &&
  python src/recommend.py --dir results/smoke \
    --n_candidates 10 --batch_size 100 \
    2>&1 | tee results/smoke/recommend.log
'

# 6. проверка повторяемости top10 (сравнение двух запусков)
cp -r results/smoke/top10.parquet results/smoke/top10_first.parquet
docker compose run --rm hw07 bash -lc '
  export PYTHONPATH=/app/src &&
  export SPARK_DRIVER_MEMORY=3g &&
  export PYSPARK_SUBMIT_ARGS="--driver-memory 3g pyspark-shell" &&
  export SPARK_MASTER="local[2]" &&
  python src/recommend.py --dir results/smoke \
    --n_candidates 10 --batch_size 100 2>&1 | tee results/smoke/recommend_rerun.log &&
  python src/compare_top10.py --dir results/smoke \
    2>&1 | tee results/smoke/repeat_run_check.log
'

# 7. тесты рекомендаций
docker compose run --rm hw07 bash -lc '
  export PYTHONPATH=/app/src &&
  export BASE_DIR=results/smoke &&
  export SPARK_DRIVER_MEMORY=3g &&
  export PYSPARK_SUBMIT_ARGS="--driver-memory 3g pyspark-shell" &&
  export SPARK_MASTER="local[2]" &&
  pytest tests/test_recommend.py -v
'

# 8. метрики на test (RMSE/MAE, dropped_frac, P@10, R@10, MAP@10, покрытия)
docker compose run --rm hw07 bash -lc '
  export PYTHONPATH=/app/src &&
  export SPARK_DRIVER_MEMORY=3g &&
  export PYSPARK_SUBMIT_ARGS="--driver-memory 3g pyspark-shell" &&
  export SPARK_MASTER="local[2]" &&
  python src/evaluate.py --dir results/smoke \
    --n_candidates 10 --batch_size 50 \
    2>&1 | tee results/smoke/evaluate.log
'

# 9. базовый метод популярности, fallback и сравнение систем
docker compose run --rm hw07 bash -lc '
  export PYTHONPATH=/app/src &&
  export SPARK_DRIVER_MEMORY=3g &&
  export PYSPARK_SUBMIT_ARGS="--driver-memory 3g pyspark-shell" &&
  export SPARK_MASTER="local[2]" &&
  python src/popularity_and_fallback.py --dir results/smoke --min_count 20 --top_n 10 &&
  python src/compare_systems.py --dir results/smoke
'
```




## Артефакты

### Задание 1 (разбиение и проверки)
- `results/smoke/train.parquet`, `valid.parquet`, `test.parquet`
- `results/smoke/split_stats.json` — `rows_source/train/valid/test`, инварианты (overlap=0, time_violations=0), профиль, cold-start доли
- `configs/config.yaml` — параметры разбиения

### Задание 2 (настройка ALS)
- `results/smoke/als_plan.json` — план (до обучения)
- `results/smoke/configuration.json`, `results/smoke/raw_measurements.csv` — журнал всех 12 запусков
- `results/smoke/als_best_config.json` — выбранная конфигурация (rank=128, regParam=0.05, maxIter=20, seed=42)
- `results/smoke/train_als.log`

### Задание 3 (top-10 и тесты)
- `results/smoke/top10.parquet` — схема `userId, movieId, rank, score`
- `results/smoke/recommend_stats.json` — счётчики short/full/empty списков
- `results/smoke/top10_first.parquet`, `results/smoke/repeat_run_check.json` — проверка повторяемости
- `results/smoke/recommend.log`, `recommend_rerun.log`, `repeat_run_check.log`
- `tests/test_recommend.py`

### Задание 4 (метрики на test)
- `results/smoke/top10_test.parquet`
- `results/smoke/metrics.json` — RMSE, MAE, dropped_frac, P@10/R@10/MAP@10, покрытия, n_test_total, n_test_pred
- `results/smoke/coverage.json` — покрытия пользователей, полных списков, каталога
- `results/smoke/evaluate.log`



### Отчёт
- `report.md` — разделы по Заданиям 1–6.


## Определения метрик (используются во всех этапах)

- **Релевантность**: фильм из оцениваемой части (`valid`/`test`) с `rating >= 4.0`.
- **P@10**: `mean(hits_u / 10)` по всем пользователям оцениваемой части; знаменатель **фиксирован = 10** и не зависит от длины списка.
- **R@10**: `mean(hits_u / |Rel_u|)` по пользователям с `|Rel_u| > 0`.
- **MAP@10**: `mean(AP@10_u)` по пользователям с `|Rel_u| > 0`, где `AP@10_u = (1/min(|Rel_u|,10)) * Σ_{r=1..10} P@r * rel_r`.
- **RMSE/MAE**: только по строкам с прогнозом (`coldStartStrategy="drop"`); отдельно сохраняется `dropped_frac`.
- **Покрытие пользователей**: доля пользователей оцениваемой части с непустым списком.
- **Покрытие полных списков**: доля пользователей с полным списком длины 10.
- **Покрытие каталога**: доля уникальных `movieId` каталога (объединение `train ∪ valid ∪ test`), попавших хотя бы в один список первых 10.
- Пользователи без релевантных фильмов исключаются из усреднения R@10 и MAP@10 и учитываются отдельным числом.


## Правила и допущения

1. Разбиение строго временное: 70/15/15, сортировка по `(timestamp, movieId)`; минимум одна запись в train; второй ключ `movieId` разрешает совпадающее время.
2. Порог релевантности `rating >= 4.0` применяется **после** разбиения.
3. ALS: явные рейтинги (`implicitPrefs=False`), `nonnegative=True`, `coldStartStrategy="drop"`, `seed=42`.
4. Параметры ALS выбираются **по P@10 на valid**; test открывается только после фиксации (`als_best_config.json`).
5. Популярность строится **только по train** (число рейтингов, второй ключ `avg_rating`, порог `min_count`).
6. Короткие списки ALS дополняются популярностью без дублей и просмотренных; для нового пользователя — полный резервный список популярности.
7. На smoke-выборке (1M) из-за ограничений памяти снижены `candidates_per_user` (10), `batch_size` (50–100), `SPARK_MASTER=local[2]`, heap 3g.


## Примечание о smoke-режиме

Ввиду того что Docker VM имеет 7.25 GiB RAM, все этапы выполнены на smoke-подвыборке 1M строк (`--limit 1000000`, `results/smoke/`). Это позволяет воспроизвести пайплайн и получить сопоставимые таблицы; параметры сетки, определения метрик и правила разбиения совпадают с полным протоколом. Для полного прогона достаточно убрать `--limit` и заменить пути `results/smoke/` на `results/` при наличии ≥12–16 GiB RAM.
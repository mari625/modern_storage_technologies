# Домашнее задание 6. Распределенные линейные модели и деревья

## Структура проекта

```text
homework_06/
├── README.md
├── report.md
├── configs/
│   └── logreg.yaml
├── src/
│   ├── gen_data.py
│   ├── distributed_logreg.py
│   ├── compare_with_spark_ml.py
│   └── train_random_forest.py
├── tests/
│   └── test_logreg.py
└── results/
    ├── metrics.json
    ├── raw_measurements.csv
    ├── learning_curve.csv
    ├── spark_ml_control.json
    ├── configs/
    │   ├── lr0.01_reg0.01/
    │   ├── ...
    │   └── raw_measurements_all.csv
    └── rf/
        ├── grid_results.csv
        └── best_model_metrics.json
```

## 1. Окружение

Для воспроизведения используется Docker. В корне проекта находится `docker-compose.yml` (1 master + 2 worker по 2 ГБ RAM и 2 ядра). Сборка и запуск:

```bash
docker-compose build --no-cache
docker-compose up -d
```

Все команды ниже выполняются **внутри контейнера `spark-master`**:

```bash
docker exec -it spark-master bash
cd /app
```

## 2. Подготовка данных

Генерация 10 млн строк с 5 признаками, бинарной меткой и стабильным разбиением по хешу `id`:

```bash
spark-submit --master spark://spark-master:7077 src/gen_data.py
```

Результат: `/opt/data/train.parquet`, `valid.parquet`, `test.parquet`.

## 3. Запуск основной модели (Задание 1)

Обучение своей распределенной логистической регрессии (SGD) с параметрами по умолчанию из конфига:

```bash
spark-submit \
  --master spark://spark-master:7077 \
  src/distributed_logreg.py \
  --config configs/logreg.yaml
```

Результаты сохраняются в `results/` (на хосте: `homework_06/results/`):
- `metrics.json` — метрики на тесте (PR-AUC, ROC-AUC, LogLoss, Accuracy, Precision, Recall).
- `raw_measurements.csv` — одна строка с метриками и временем.
- `learning_curve.csv` — журнал обучения.
- `weights_w.npy`, `weights_b.npy` — веса модели.


## 4. Эксперименты: 3 шага × 2 регуляризации (Задание 1)

Скрипт запускает 6 конфигураций и сохраняет результаты каждой в `results/configs/lr<lr>_reg<reg>/`:

```bash
chmod +x run_experiments.sh
./run_experiments.sh
```

После завершения в `results/configs/` появится `raw_measurements_all.csv` — сводная таблица со всеми 6 запусками (для отчета).

## 5. Автоматические тесты (Задание 2)

```bash
pytest tests/test_logreg.py -v -p no:cacheprovider > results/tests_passed.txt
```

Лог успешного прохождения всех 6 тестов сохраняется в `results/tests_passed.txt`.

## 6. Сравнение с Spark ML LogisticRegression (Задание 2)

```bash
spark-submit \
  --master spark://spark-master:7077 \
  src/compare_with_spark_ml.py
```

Результаты сохраняются в `results/spark_ml_control.json` (PR-AUC, LogLoss, коэффициенты, intercept).

## 7. Случайный лес Spark MLlib (Задание 3)

```bash
spark-submit \
  --master spark://spark-master:7077 \
  src/train_random_forest.py
```

Результаты сохраняются в `results/rf/`:
- `grid_results.csv` — все 6 запусков с параметрами и валидационными метриками.
- `best_model_metrics.json` — лучшая модель: параметры, тестовые метрики, время, важности признаков.

## 8. Отчет (Задания 1–5)

Полный текст отчета с таблицами, сравнениями и обоснованием выбора модели находится в `report.md`.

## 9. Ключевые артефакты

| Файл | Что содержит |
| :--- | :--- |
| `results/metrics.json` | Метрики SGD на тесте |
| `results/raw_measurements.csv` | Время и метрики SGD |
| `results/learning_curve.csv` | Журнал обучения SGD |
| `results/learning_curve.png` | График кривой обучения |
| `results/tests_passed.txt` | Лог пройденных тестов (6/6 PASSED) |
| `results/spark_ml_control.json` | Метрики и коэффициенты Spark ML LR |
| `results/configs/raw_measurements_all.csv` | Таблица 6 конфигураций SGD |
| `results/rf/grid_results.csv` | Таблица 6 конфигураций RF |
| `results/rf/best_model_metrics.json` | Метрики лучшего RF на тесте |

## 10. Замечания по воспроизводимости

- Все скрипты запускаются внутри Docker-контейнера `spark-master`.
- Данные генерируются детерминированно (seed=42, хеш от `id`).
- Тестовая часть (`split >= 85`) **не участвует** в подборе гиперпараметров, используется только для финальной оценки.
- Разбиение фиксировано через `repartition(16)` для всех моделей.
- Порог бинаризации зафиксирован на уровне 0.5 для всех моделей в финальном сравнении.


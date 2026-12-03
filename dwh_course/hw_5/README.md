# HW5: Кластеризация на больших данных (Distributed K-Means)

## 1. Требования к окружению

*   **Docker** и **Docker Compose**.

*   **Python 3.11** (внутри контейнера).

*   **PySpark 3.5.0** (устанавливается внутри образа `jupyter/pyspark-notebook`).

*   **Библиотеки Python:** `pandas`, `scikit-learn`, `numpy`, `matplotlib`, `tabulate`, `pyarrow`, `pytest`.

*   **Java 11** (включена в образ).

## 2. Команда получения данных
Данные генерируются синтетически для обеспечения воспроизводимости.
```bash
docker compose up -d

docker exec -it hse-dwh-hw5-spark bash
cd /home/jovyan/work

pip install pandas scikit-learn numpy matplotlib tabulate pyarrow pytest

python src/generate_data.py
python src/prepare_data.py
```

3. Команда тестов

Для запуска всех автоматических тестов (Задание 3) выполните:

```bash
pytest tests/test_kmeans.py -v
```

4. Команда полного запуска

Для воспроизведения всех экспериментов, графиков и сравнений (Задания 4 и 5) выполните последовательно:

```bash

# 1. Эксперименты и графики
python src/experiments.py
python src/plot_elbow.py

# 2. Расчет силуэта
python src/silhouette.py

# 3. Сравнение с MLlib
python src/compare_mllib.py
```

5. Ожидаемые выходные файлы

После полного запуска в директории `results/` появятся:

`data_profile.json` — профиль данных.

`centers.json` — финальные центры кластеров.

`history.csv` — журнал итераций (`WCSS`, сдвиг, время).

`predictions.parquet` — назначенные кластеры для каждого объекта.

`experiments_data.csv` — сырые данные экспериментов по инициализации и выбору `k`.

`silhouette_results.csv` — оценки силуэта.

`raw_measurements.csv` и `summary_measurements.csv` — замеры времени и памяти для MLlib.

`plots/elbow_random.png` и `plots/elbow_kmeansplusplus.png` — графики.

6. Оценка требуемых ресурсов

`RAM`: минимум 6-8 GB (в Docker Compose выделено 7 GB).

`CPU`: минимум 2 ядра (в Docker Compose выделено 2.0).

Диск: около 500 MB для данных и результатов.

Время: Полный пайплайн выполняется около 5-10 минут на 2 `CPU`.


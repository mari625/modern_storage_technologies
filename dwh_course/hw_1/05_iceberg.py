"""Шаг 3. Две записи в учебную Iceberg-таблицу из одного Parquet-набора."""

from pyspark.sql import SparkSession, functions as F

STUDENT = "korneva"
DATASET = "wikipedia_pageviews_2020"
TABLE = f"lakehouse.{STUDENT}.{DATASET}"
PARQUET_PATH = "s3a://datalake/warehouse/pageviews_parquet"
BOUNDARY = "2020-03-01"


def snapshot_ids(spark):
    return {row.snapshot_id for row in
            spark.sql(f"SELECT snapshot_id FROM {TABLE}.snapshots").collect()}


def show_snapshots(spark, note: str):
    print(f"\n== snapshots ({note}) ==")
    print(f"-- Spark: SELECT * FROM {TABLE}.snapshots")
    print(f"-- Trino: SELECT * FROM lakehouse.{STUDENT}.\"{DATASET}$snapshots\"")
    spark.sql(f"""
        SELECT snapshot_id,
               committed_at,
               operation,
               summary['total-records'] AS total_records
        FROM {TABLE}.snapshots
        ORDER BY committed_at
    """).show(100, truncate=False)


def main():
    spark = (SparkSession.builder.appName("iceberg-pageviews")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    try:
        print("== Проверяем две непересекающиеся порции до записи ==")
        source = spark.read.parquet(PARQUET_PATH)
        before_boundary = F.col("date") < F.lit(BOUNDARY).cast("date")
        after_boundary = F.col("date") >= F.lit(BOUNDARY).cast("date")

        metrics = source.agg(
            F.count("*").alias("rows"),
            F.countDistinct("date", "article").alias("unique_keys"),
            F.sum(F.when(before_boundary, 1).otherwise(0)).alias("first_batch"),
            F.sum(F.when(after_boundary, 1).otherwise(0)).alias("second_batch"),
            F.sum(F.when(F.col("date").isNull(), 1).otherwise(0)).alias("bad_dates"),
            F.sum(F.when(F.col("views") < 0, 1).otherwise(0)).alias("negative_views"),
        ).first()

        overlap = source.filter(before_boundary & after_boundary).count()

        if (metrics.rows == 0
                or metrics.unique_keys != metrics.rows
                or metrics.bad_dates
                or metrics.negative_views
                or not metrics.first_batch
                or not metrics.second_batch
                or metrics.first_batch + metrics.second_batch != metrics.rows
                or overlap != 0):
            raise ValueError(
                f"Нужны уникальные ключи (date, article), согласованные даты, "
                f"неотрицательные views и две непустые непересекающиеся порции: "
                f"{metrics.asDict()}, overlap={overlap}"
            )

        print(f"Проверки до записи: {metrics.asDict()}")
        print(f"Всего строк:        {metrics.rows:,}")
        print(f"Уникальных ключей:  {metrics.unique_keys:,} (date, article)")
        print(f"Порция 1 (< {BOUNDARY}):  {metrics.first_batch:,}")
        print(f"Порция 2 (>= {BOUNDARY}): {metrics.second_batch:,}")
        print(f"Сумма порций = total: {metrics.first_batch + metrics.second_batch == metrics.rows}")
        print(f"Пересечение порций:   {overlap}")

        spark.sql(f"CREATE DATABASE IF NOT EXISTS lakehouse.{STUDENT}")
        previous_ids = snapshot_ids(spark) if spark.catalog.tableExists(TABLE) else set()

        print(f"\n== Запись 1: CTAS первой порции, date < {BOUNDARY} ==")
        spark.sql(f"""
            CREATE OR REPLACE TABLE {TABLE}
            USING iceberg
            PARTITIONED BY (months(date))
            AS SELECT * FROM parquet.`{PARQUET_PATH}`
            WHERE date < DATE '{BOUNDARY}'
        """)
        first_count = spark.table(TABLE).count()
        if first_count != metrics.first_batch:
            raise ValueError("Число строк после CTAS не совпало с первой порцией")
        after_first_ids = snapshot_ids(spark)
        print(f"После записи 1: {first_count:,} строк; "
              f"новые snapshots: {sorted(after_first_ids - previous_ids)}")

        print(f"\n== Запись 2: INSERT второй порции, date >= {BOUNDARY} ==")
        spark.sql(f"""
            INSERT INTO {TABLE}
            SELECT * FROM parquet.`{PARQUET_PATH}`
            WHERE date >= DATE '{BOUNDARY}'
        """)
        final = spark.table(TABLE).agg(
            F.count("*").alias("rows"),
            F.countDistinct("date", "article").alias("unique_keys"),
        ).first()
        if final.rows != metrics.rows or final.unique_keys != metrics.rows:
            raise ValueError(f"Финальные строки/ключи не совпали: {final}")
        after_second_ids = snapshot_ids(spark)
        print(f"После записи 2: {final.rows:,} строк; "
              f"новые snapshots: {sorted(after_second_ids - after_first_ids)}")
        print("Проверка: все строки Parquet сохранены в Iceberg "
              "без дублей ключа (date, article).")

        show_snapshots(spark, "после двух записей")

        print("\n== Тот же аналитический вопрос: pageviews за январь–апрель 2020 ==")
        print(f"""
SELECT count(*)   AS pageviews,
       avg(views) AS mean_views
FROM {TABLE}
WHERE date >= DATE '2020-01-01'
  AND date <  DATE '2020-05-01'
""".strip())
        spark.sql(f"""
            SELECT count(*)   AS pageviews,
                   avg(views) AS mean_views
            FROM {TABLE}
            WHERE date >= DATE '2020-01-01'
              AND date <  DATE '2020-05-01'
        """).show(truncate=False)
        print("Вторая порция не меняет результат за январь–апрель, "
              "но увеличивает общее число строк.")

        print("\n== Схема из метаданных Iceberg ==")
        spark.sql(f"DESCRIBE TABLE {TABLE}").show(30, truncate=False)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
import os
import time

from pyspark.sql import SparkSession, functions as F, types as T


RAW_CSV_PATH   = "s3a://raw/korneva/wikipedia_pageviews_2020/source.csv"
ACCEPTED_PATH  = "s3a://datalake/warehouse/pageviews_accepted"
REJECTED_PATH  = "s3a://datalake/warehouse/pageviews_rejected"
PARQUET_PATH   = "s3a://datalake/warehouse/pageviews_parquet"

PAGEVIEWS_SCHEMA = T.StructType([
    T.StructField("date",    T.DateType(),   nullable=False),
    T.StructField("article", T.StringType(), nullable=False),
    T.StructField("views",   T.LongType(),   nullable=False),
    T.StructField("rank",    T.IntegerType(), nullable=True),
])


SAMPLE_START = "2020-01-01"
SAMPLE_END   = "2020-04-29"

QUERY = """
    SELECT count(*)   AS pageviews,
           avg(views) AS mean_views
    FROM {view}
    WHERE date >= DATE '2020-01-01'
      AND date <  DATE '2020-05-01'
"""


def dir_size_mb(spark, path):
    jvm = spark._jvm
    conf = spark._jsc.hadoopConfiguration()
    fs = jvm.org.apache.hadoop.fs.FileSystem.get(jvm.java.net.URI.create(path), conf)
    summary = fs.getContentSummary(jvm.org.apache.hadoop.fs.Path(path))
    return summary.getLength() / 1024 / 1024


def load_raw_csv(spark, path):
    print("== Чтение raw CSV с явной схемой ==")
    df = (
        spark.read
        .option("header", True)
        .schema(PAGEVIEWS_SCHEMA)
        .option("mode", "PERMISSIVE")
        .option("dateFormat", "yyyy-MM-dd")
        .option("nullValue", "")
        .csv(path)
    )
    df.printSchema()
    return df


def dq_checks(df):
    total = df.count()
    if total == 0:
        raise ValueError("датасет пуст")
    print(f"DQ: всего строк = {total:,}")

    required = {"date", "article", "views"}
    missing = required - set(df.columns)
    if missing:
        raise ValueError(f"нет ключевых столбцов: {missing}")
    print(f"ключевые столбцы на месте: {sorted(required)}")

    bad_dates = df.filter(F.col("date").isNull()).count()
    print(f"нераспарсенных дат = {bad_dates}")
    if bad_dates == total:
        raise ValueError("ни одна дата не распарсилась")

    negative_views = df.filter(F.col("views") < 0).count()
    print(f"строк с views < 0 = {negative_views}")

    null_article = df.filter(F.col("article").isNull()).count()
    null_share = null_article / total
    print(f"NULL в ключевом поле 'article' = {null_article} "
          f"({null_share:.4%})")

    return {
        "total": total,
        "bad_dates": bad_dates,
        "negative_views": negative_views,
        "null_article": null_article,
        "null_share": null_share,
    }

def split_accepted_rejected(df):
    reject_condition = (
        F.col("date").isNull()
        | (F.col("date") < F.lit(SAMPLE_START).cast("date"))
        | (F.col("date") > F.lit(SAMPLE_END).cast("date"))
        | F.col("article").isNull()
        | (F.trim(F.col("article")) == "")
        | (F.col("views") < 0)
        | (F.col("rank").isNotNull() & (F.col("rank") < 1))
    )

    rejected = (
        df.filter(reject_condition)
          .withColumn(
              "reject_reason",
              F.when(F.col("date").isNull(), "unparsable_date")
               .when((F.col("date") < F.lit(SAMPLE_START).cast("date"))
                     | (F.col("date") > F.lit(SAMPLE_END).cast("date")),
                     "out_of_range")
               .when(F.col("article").isNull() | (F.trim(F.col("article")) == ""),
                     "missing_article")
               .when(F.col("views") < 0, "negative_views")
               .when(F.col("rank").isNotNull() & (F.col("rank") < 1), "invalid_rank")
               .otherwise("unknown")
          )
    )

    accepted = df.filter(~reject_condition)
    return accepted, rejected


def main():
    spark = (
        SparkSession.builder
        .appName("wikimedia-pageviews-pipeline")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        raw_df = load_raw_csv(spark, RAW_CSV_PATH)
        raw_df.cache()

        print("\n== DQ-проверки ==")
        dq_checks(raw_df)

        print("\n== Разделение на accepted / rejected ==")
        accepted_df, rejected_df = split_accepted_rejected(raw_df)
        accepted_df.cache()
        rejected_df.cache()

        n_raw = raw_df.count()
        n_accepted = accepted_df.count()
        n_rejected = rejected_df.count()

        print(f"raw = {n_raw:,}; accepted = {n_accepted:,}; rejected = {n_rejected:,}")

        if n_raw != n_accepted + n_rejected:
            raise ValueError(
                f"DQ FAIL: raw({n_raw}) != accepted({n_accepted}) + rejected({n_rejected})"
            )
        print("DQ OK: raw = accepted + rejected")

        if n_rejected > 0:
            print("Разбивка rejected по причинам:")
            rejected_df.groupBy("reject_reason").count().show(truncate=False)
            (
                rejected_df.write
                .mode("overwrite")
                .parquet(REJECTED_PATH)
            )
            print(f"Rejected -> {REJECTED_PATH}")
        else:
            print("Отклонённых строк нет — reject-путь пропущен "
                  "(нулевой результат воспроизводим)")

        print("\n== Parquet: snappy, партиции по date ==")
        (
            accepted_df.write
            .mode("overwrite")
            .option("compression", "snappy")
            .partitionBy("date")
            .parquet(ACCEPTED_PATH)
        )

        accepted_back = spark.read.parquet(ACCEPTED_PATH)
        before_types = {f.name: f.dataType for f in accepted_df.schema.fields}
        after_types  = {f.name: f.dataType for f in accepted_back.schema.fields}
        if before_types != after_types:
            raise ValueError("имена/типы полей изменились после записи Parquet")

        n_after = accepted_back.count()
        if n_after != n_accepted:
            raise ValueError(
                f"строки изменились: accepted={n_accepted}, parquet={n_after}"
            )
        print(f"Строки accepted = Parquet: {n_after:,}")

        (
            accepted_df.write
            .mode("overwrite")
            .parquet(PARQUET_PATH)
        )
        print(f"Parquet для SQL -> {PARQUET_PATH}")

        raw_mb = dir_size_mb(spark, RAW_CSV_PATH)
        acc_mb = dir_size_mb(spark, ACCEPTED_PATH)
        pq_mb  = dir_size_mb(spark, PARQUET_PATH)
        print(f"\nРазмер raw CSV:        {raw_mb:.2f} МиБ")
        print(f"Размер accepted:       {acc_mb:.2f} МиБ")
        print(f"Размер Parquet для SQL:{pq_mb:.2f} МиБ")
        if pq_mb > 0:
            print(f"Отношение CSV/Parquet: {raw_mb / pq_mb:.2f}")

        raw_df.createOrReplaceTempView("pageviews_csv")
        accepted_back.createOrReplaceTempView("pageviews_parquet")

        print("\n== Один запрос: COVID-статьи, avg и sum просмотров по дням ==")
        print("По 3 замера каждого формата; первый — отдельно. "
              "Это не холодный старт: проверки и запись уже читали данные.")

        results = {}
        for trial in range(1, 4):
            formats = ("csv", "parquet") if trial % 2 else ("parquet", "csv")
            for fmt in formats:
                started = time.perf_counter()
                rows = spark.sql(QUERY.format(view=f"pageviews_{fmt}")).collect()
                elapsed = time.perf_counter() - started
                if results and rows != next(iter(results.values())):
                    raise ValueError(f"Результат запроса изменился: {fmt}")
                results[fmt] = rows
                label = "первый замер" if trial == 1 else f"повтор {trial}"
                print(f"{fmt.upper()}, {label}: {elapsed:.3f} с; "
                      f"строк в результате: {len(rows)}")
        print("Результаты CSV = Parquet во всех замерах.")
        print("Время зависит от кэшей, прогрева, файлов и среды; "
              "преимущество формата по скорости не гарантируется.")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
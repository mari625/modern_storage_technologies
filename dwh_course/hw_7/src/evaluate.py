import os
os.environ.setdefault(
    "PYSPARK_SUBMIT_ARGS",
    f"--driver-memory {os.getenv('SPARK_DRIVER_MEMORY', '3g')} pyspark-shell",
)

import argparse
import json
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import Window
from pyspark.ml.recommendation import ALS


def build_spark():
    return (
        SparkSession.builder
        .appName("hw07_evaluate")
        .master(os.getenv("SPARK_MASTER", "local[2]"))
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "0.0.0.0")
        .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "3g"))
        .config("spark.sql.shuffle.partitions", "32")
        .config("spark.default.parallelism", "2")
        .config("spark.memory.fraction", "0.6")
        .config("spark.memory.storageFraction", "0.1")
        .config("spark.ui.enabled", "false")
        .config("spark.local.dir", "/tmp/spark")
        .config("spark.sql.adaptive.enabled", "true")
        .getOrCreate()
    )


def log(msg):
    print(f"\n>>> {msg}", flush=True)


def _done(path, marker="_BATCHES_DONE"):
    return os.path.exists(os.path.join(path, marker))


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--dir", default="results/smoke")
    p.add_argument("--best", default=None)
    p.add_argument("--n_candidates", type=int, default=10)
    p.add_argument("--batch_size", type=int, default=50)
    args = p.parse_args()

    base = args.dir
    best_path = args.best or os.path.join(base, "als_best_config.json")
    with open(best_path) as f:
        best = json.load(f)

    train_path = os.path.join(base, "train.parquet")
    valid_path = os.path.join(base, "valid.parquet")
    test_path = os.path.join(base, "test.parquet")
    top10_test_path = os.path.join(base, "top10_test.parquet")
    marker = "_BATCHES_DONE"

    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    log("ALS fit")
    train = spark.read.parquet(train_path).cache()
    train.count()

    als = ALS(
        userCol="userId", itemCol="movieId", ratingCol="rating",
        coldStartStrategy=best.get("coldStartStrategy", "drop"),
        implicitPrefs=bool(best.get("implicitPrefs", False)),
        nonnegative=bool(best.get("nonnegative", True)),
        rank=int(best["rank"]),
        maxIter=int(best["maxIter"]),
        regParam=float(best["regParam"]),
        seed=int(best["seed"]),
    )
    model = als.fit(train)

    log("RMSE/MAE on test")
    test = spark.read.parquet(test_path)
    n_test_total = test.count()

    pred = model.transform(test)
    n_test_pred = pred.count()
    dropped_frac = 1.0 - (n_test_pred / n_test_total) if n_test_total else 0.0

    agg = pred.select(
        F.sqrt(F.avg((F.col("rating") - F.col("prediction")) ** 2)).alias("rmse"),
        F.avg(F.abs(F.col("rating") - F.col("prediction"))).alias("mae"),
    ).first()
    rmse_val = float(agg["rmse"]) if agg["rmse"] is not None else float("nan")
    mae_val = float(agg["mae"]) if agg["mae"] is not None else float("nan")

    if not _done(top10_test_path, marker):
        log("collect test userIds")
        user_ids = [r["userId"] for r in test.select("userId").distinct().collect()]
        log(f"test users: {len(user_ids)}, batch_size: {args.batch_size}, "
            f"n_candidates: {args.n_candidates}")

        seen = train.select("userId", "movieId").distinct()

        first = True
        n_batches = (len(user_ids) + args.batch_size - 1) // args.batch_size
        for start in range(0, len(user_ids), args.batch_size):
            batch = user_ids[start:start + args.batch_size]
            batch_df = spark.createDataFrame([(int(u),) for u in batch], "userId INT")
            raw = model.recommendForUserSubset(batch_df, args.n_candidates)
            cand = (
                raw.select("userId", F.explode("recommendations").alias("rec"))
                   .select("userId",
                           F.col("rec.movieId").alias("movieId"),
                           F.col("rec.rating").alias("score"))
            )
            fresh = cand.join(seen, ["userId", "movieId"], "left_anti")
            w = Window.partitionBy("userId").orderBy(F.desc("score"), F.col("movieId").asc())
            top = (
                fresh.withColumn("rank", F.row_number().over(w))
                     .where(F.col("rank") <= 10)
                     .select("userId", "movieId", "rank", "score")
            )
            mode = "overwrite" if first else "append"
            top.write.mode(mode).parquet(top10_test_path)
            first = False
            log(f"batch {start // args.batch_size + 1}/{n_batches} written")

        os.makedirs(top10_test_path, exist_ok=True)
        with open(os.path.join(top10_test_path, marker), "w") as f:
            f.write("done\n")
        log("top10_test written")
    else:
        log("top10_test exists, reuse")

    del model
    train.unpersist()

    log("metrics on test")
    top10 = spark.read.parquet(top10_test_path).cache()
    top10.count()

    test_users = test.select("userId").distinct()
    n_test_users = test_users.count()

    relevant = (
        test.where(F.col("rating") >= 4.0)
            .select("userId", "movieId").distinct()
            .withColumn("is_rel", F.lit(1))
    )
    n_test_users_with_rel = relevant.select("userId").distinct().count()

    ranked = (
        top10.join(relevant, ["userId", "movieId"], "left")
             .fillna({"is_rel": 0})
    )

    w = Window.partitionBy("userId").orderBy("rank")
    ranked = (
        ranked
        .withColumn("cum_hits", F.sum("is_rel").over(w))
        .withColumn("p_at_r", F.col("cum_hits") / F.col("rank"))
        .withColumn("ap_term", F.when(F.col("is_rel") == 1, F.col("p_at_r")).otherwise(F.lit(0.0)))
    )

    per_user = ranked.groupBy("userId").agg(
        F.sum("is_rel").alias("hits"),
        F.count("*").alias("returned"),
        F.sum("ap_term").alias("ap_sum"),
    )

    rel_per_user = relevant.groupBy("userId").agg(F.count("*").alias("rel_u"))

    p10_df = (
        test_users.join(per_user, "userId", "left")
                  .fillna({"hits": 0})
                  .select((F.col("hits") / F.lit(10.0)).alias("p"))
    )
    p_at_10 = float(p10_df.agg(F.avg("p")).first()[0])

    joined_rel = per_user.join(rel_per_user, "userId", "inner")
    n_users_with_rel = joined_rel.count()

    if n_users_with_rel > 0:
        r_at_10 = float(
            joined_rel.select(F.avg(F.col("hits") / F.col("rel_u")).alias("r")).first()["r"]
        )
        map_at_10 = float(
            joined_rel.select(
                F.avg(F.col("ap_sum") / F.least(F.col("rel_u"), F.lit(10)).cast("double")).alias("m")
            ).first()["m"]
        )
    else:
        r_at_10 = float("nan")
        map_at_10 = float("nan")

    users_with_list = per_user.count()
    user_coverage = users_with_list / n_test_users if n_test_users else 0.0

    full_lists = per_user.where(F.col("returned") == 10).count()
    list_coverage = full_lists / n_test_users if n_test_users else 0.0

    catalog = (
        spark.read.parquet(train_path).select("movieId")
        .union(spark.read.parquet(valid_path).select("movieId"))
        .union(spark.read.parquet(test_path).select("movieId"))
        .distinct()
    )
    n_catalog = catalog.count()
    top10_items = top10.select("movieId").distinct().count()
    catalog_coverage = top10_items / n_catalog if n_catalog else 0.0

    top10.unpersist()

    metrics = {
        "n_test_total_rows": int(n_test_total),
        "n_test_pred_rows": int(n_test_pred),
        "dropped_frac_test": dropped_frac,
        "rmse_test": rmse_val,
        "mae_test": mae_val,
        "p_at_10_test": p_at_10,
        "r_at_10_test": r_at_10,
        "map_at_10_test": map_at_10,
        "n_test_users": int(n_test_users),
        "n_test_users_with_rel": int(n_test_users_with_rel),
        "n_users_with_list": int(users_with_list),
        "n_full_lists": int(full_lists),
        "user_coverage_test": user_coverage,
        "list_coverage_test": list_coverage,
        "n_catalog": int(n_catalog),
        "n_top10_unique_items": int(top10_items),
        "catalog_coverage_test": catalog_coverage,
        "best_config": best,
    }
    coverage = {
        "user_coverage": user_coverage,
        "list_coverage": list_coverage,
        "catalog_coverage": catalog_coverage,
        "n_users_with_list": int(users_with_list),
        "n_full_lists": int(full_lists),
        "n_test_users": int(n_test_users),
        "n_catalog": int(n_catalog),
        "n_top10_unique_items": int(top10_items),
    }

    with open(os.path.join(base, "metrics.json"), "w") as f:
        json.dump(metrics, f, indent=2)
    with open(os.path.join(base, "coverage.json"), "w") as f:
        json.dump(coverage, f, indent=2)

    log("metrics: " + json.dumps(metrics, indent=2))
    log("coverage: " + json.dumps(coverage, indent=2))
    spark.stop()


if __name__ == "__main__":
    main()
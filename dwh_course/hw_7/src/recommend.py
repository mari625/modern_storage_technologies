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
        .appName("hw07_recommend")
        .master(os.getenv("SPARK_MASTER", "local[2]"))
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "0.0.0.0")
        .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "3g"))
        .config("spark.sql.shuffle.partitions", "64")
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


def _done(path, marker="_SUCCESS"):
    return os.path.exists(os.path.join(path, marker))


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--dir", default="results/smoke")
    p.add_argument("--best", default=None)
    p.add_argument("--n_candidates", type=int, default=10)
    p.add_argument("--batch_size", type=int, default=100)
    args = p.parse_args()

    base = args.dir
    best_path = args.best or os.path.join(base, "als_best_config.json")
    with open(best_path) as f:
        best = json.load(f)

    train_path = os.path.join(base, "train.parquet")
    cand_path = os.path.join(base, "_candidates.parquet")
    cand_marker = "_BATCHES_DONE"
    top10_path = os.path.join(base, "top10.parquet")
    stats_path = os.path.join(base, "recommend_stats.json")

    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    train = spark.read.parquet(train_path).cache()
    train.count()

    log("ALS fit")
    als = ALS(
        userCol="userId",
        itemCol="movieId",
        ratingCol="rating",
        coldStartStrategy=best.get("coldStartStrategy", "drop"),
        implicitPrefs=bool(best.get("implicitPrefs", False)),
        nonnegative=bool(best.get("nonnegative", True)),
        rank=int(best["rank"]),
        maxIter=int(best["maxIter"]),
        regParam=float(best["regParam"]),
        seed=int(best["seed"]),
    )
    model = als.fit(train)

    if not _done(cand_path, cand_marker):
        log("collect userIds")
        user_ids = [r["userId"] for r in train.select("userId").distinct().collect()]
        log(f"total users: {len(user_ids)}, batch_size: {args.batch_size}, "
            f"n_candidates: {args.n_candidates}")

        first = True
        n_batches = (len(user_ids) + args.batch_size - 1) // args.batch_size
        for start in range(0, len(user_ids), args.batch_size):
            batch = user_ids[start:start + args.batch_size]
            batch_df = spark.createDataFrame(
                [(int(u),) for u in batch], "userId INT"
            )
            raw = model.recommendForUserSubset(batch_df, args.n_candidates)
            cand = (
                raw.select("userId", F.explode("recommendations").alias("rec"))
                   .select(
                       "userId",
                       F.col("rec.movieId").alias("movieId"),
                       F.col("rec.rating").alias("score"),
                   )
            )
            mode = "overwrite" if first else "append"
            cand.write.mode(mode).parquet(cand_path)
            first = False
            log(f"batch {start // args.batch_size + 1}/{n_batches} written "
                f"({len(batch)} users)")

        os.makedirs(cand_path, exist_ok=True)
        with open(os.path.join(cand_path, cand_marker), "w") as f:
            f.write("done\n")
        log("candidates written")
    else:
        log(f"candidates exist, reuse: {cand_path}")

    del model

    log("exclude seen + rank + top10")
    cand = spark.read.parquet(cand_path)
    seen = train.select("userId", "movieId").distinct()
    fresh = cand.join(seen, ["userId", "movieId"], "left_anti")

    w = Window.partitionBy("userId").orderBy(F.desc("score"), F.col("movieId").asc())
    top10 = (
        fresh
        .withColumn("rank", F.row_number().over(w))
        .where(F.col("rank") <= 10)
        .select("userId", "movieId", "rank", "score")
    )
    top10.write.mode("overwrite").parquet(top10_path)
    log(f"wrote {top10_path}")

    train.unpersist()

    log("stats")
    saved = spark.read.parquet(top10_path).cache()
    saved.count()

    per_user = saved.groupBy("userId").agg(
        F.count("*").alias("n"),
        F.max("rank").alias("max_rank"),
    )
    n_users_with_list = per_user.count()
    n_short = per_user.where(F.col("n") < 10).count()
    n_full = per_user.where(F.col("n") == 10).count()
    saved.unpersist()

    n_train_users = (
        spark.read.parquet(train_path).select("userId").distinct().count()
    )
    n_without_list = n_train_users - n_users_with_list

    stats = {
        "n_train_users": n_train_users,
        "n_users_with_list": n_users_with_list,
        "n_users_without_list": n_without_list,
        "n_short_lists (<10)": n_short,
        "n_full_lists (==10)": n_full,
        "share_short_lists": n_short / max(1, n_users_with_list),
        "n_candidates": args.n_candidates,
        "batch_size": args.batch_size,
        "best_config": best,
    }
    with open(stats_path, "w") as f:
        json.dump(stats, f, indent=2)
    log("recommend stats: " + json.dumps(stats, indent=2))
    spark.stop()


if __name__ == "__main__":
    main()
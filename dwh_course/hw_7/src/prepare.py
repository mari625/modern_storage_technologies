import os

os.environ.setdefault(
    "PYSPARK_SUBMIT_ARGS",
    f"--driver-memory {os.getenv('SPARK_DRIVER_MEMORY', '4g')} pyspark-shell",
)

import argparse
import json
import yaml
from pyspark import StorageLevel
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

SCHEMA = "userId INT, movieId INT, rating DOUBLE, timestamp LONG"
KEY = ["userId", "movieId", "timestamp"]


def load_config(path):
    if path and os.path.exists(path):
        with open(path) as f:
            return yaml.safe_load(f)
    return {}


def build_spark(app_name: str, shuffle_partitions: str = "256") -> SparkSession:
    return (
        SparkSession.builder
        .appName(app_name)
        .master(os.getenv("SPARK_MASTER", "local[3]"))
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "0.0.0.0")
        .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "4g"))
        .config("spark.sql.shuffle.partitions", shuffle_partitions)
        .config("spark.default.parallelism", "3")
        .config("spark.memory.fraction", "0.5")
        .config("spark.memory.storageFraction", "0.2")
        .config("spark.buffer.pageSize", "8m")
        .config("spark.ui.enabled", "false")
        .config("spark.local.dir", "/tmp/spark")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .getOrCreate()
    )


def log(msg):
    print(f"\n>>> {msg}", flush=True)


def _done(path):
    return os.path.exists(os.path.join(path, "_SUCCESS"))


def materialize_dedup(spark, ratings_path, work_dir, limit=None):
    dedup_path = os.path.join(work_dir, "_ratings_dedup.parquet")
    if _done(dedup_path):
        log(f"dedup exists, reuse: {dedup_path}")
        return dedup_path
    log(f"read CSV: {ratings_path} (limit={limit})")
    df = spark.read.option("header", True).schema(SCHEMA).csv(ratings_path)
    if limit:
        df = df.limit(limit)
    df = df.dropDuplicates(KEY)
    log(f"write dedup -> {dedup_path}")
    df.write.mode("overwrite").parquet(dedup_path)
    return dedup_path


def _assign_parts(df, train_frac, valid_frac, min_train, tie_breaker):
    by_user = Window.partitionBy("userId")
    ordered = Window.partitionBy("userId").orderBy("timestamp", tie_breaker)
    train_end = F.greatest(
        F.lit(min_train),
        F.floor(F.col("n_user") * F.lit(train_frac)).cast("int"),
    )
    valid_end = F.greatest(
        train_end,
        F.floor(F.col("n_user") * F.lit(train_frac + valid_frac)).cast("int"),
    )
    return (
        df
        .withColumn("n_user", F.count("*").over(by_user))
        .withColumn("rn", F.row_number().over(ordered))
        .withColumn("train_end", train_end)
        .withColumn("valid_end", valid_end)
        .withColumn(
            "part",
            F.when(F.col("rn") <= F.col("train_end"), "train")
             .when(F.col("rn") <= F.col("valid_end"), "valid")
             .otherwise("test"),
        )
        .drop("n_user", "rn", "train_end", "valid_end")
    )


def materialize_split(spark, dedup_path, work_dir, cfg):
    split_path = os.path.join(work_dir, "_split.parquet")
    if _done(split_path):
        log(f"split exists, reuse: {split_path}")
        return split_path

    train_frac = float(cfg.get("train_frac", 0.70))
    valid_frac = float(cfg.get("valid_frac", 0.15))
    min_train = int(cfg.get("min_train", 1))
    tie_breaker = cfg.get("tie_breaker", "movieId")
    n_buckets = int(cfg.get("buckets", 4))

    ratings = spark.read.parquet(dedup_path)

    if n_buckets <= 1:
        log("write split (single pass)")
        ranked = _assign_parts(ratings, train_frac, valid_frac, min_train, tie_breaker)
        ranked.write.mode("overwrite").partitionBy("part").parquet(split_path)
        return split_path

    log(f"write split (bucketed, n_buckets={n_buckets})")
    ratings = ratings.withColumn(
        "_bucket", F.pmod(F.hash("userId"), F.lit(n_buckets)).cast("int")
    )
    first = True
    for b in range(n_buckets):
        log(f"  bucket {b}/{n_buckets}")
        part_df = ratings.where(F.col("_bucket") == b).drop("_bucket")
        ranked = _assign_parts(part_df, train_frac, valid_frac, min_train, tie_breaker)
        mode = "overwrite" if first else "append"
        ranked.write.mode(mode).partitionBy("part").parquet(split_path)
        first = False
    return split_path


def write_final(spark, split_path, out_dir):
    split = spark.read.parquet(split_path)
    for part in ("train", "valid", "test"):
        target = os.path.join(out_dir, f"{part}.parquet")
        if _done(target):
            log(f"{part} exists, skip: {target}")
            continue
        log(f"write {part} -> {target}")
        split.where(f"part='{part}'").drop("part").write.mode("overwrite").parquet(target)


def compute_checks(spark, dedup_path, split_path):
    log("load source + split")
    n_source = spark.read.parquet(dedup_path).count()
    split_all = spark.read.parquet(split_path).persist(StorageLevel.MEMORY_AND_DISK)
    split_all.count()

    part_counts = dict(split_all.groupBy("part").count().collect())
    n_train = part_counts.get("train", 0)
    n_valid = part_counts.get("valid", 0)
    n_test = part_counts.get("test", 0)
    log(f"rows: source={n_source} train={n_train} valid={n_valid} test={n_test}")
    assert n_source == n_train + n_valid + n_test, "row count mismatch"

    log("overlap check (single pass)")
    n_overlap = split_all.groupBy(*KEY).count().filter("count > 1").count()
    assert n_overlap == 0, f"overlap rows: {n_overlap}"
    overlap_tv = overlap_vt = overlap_tt = 0
    log("overlap: OK (0 duplicate keys across parts)")

    log("time order check")
    agg = split_all.groupBy("userId").agg(
        F.max(F.when(F.col("part") == "train", F.col("timestamp"))).alias("tr_max"),
        F.min(F.when(F.col("part") == "valid", F.col("timestamp"))).alias("va_min"),
        F.max(F.when(F.col("part") == "valid", F.col("timestamp"))).alias("va_max"),
        F.min(F.when(F.col("part") == "test", F.col("timestamp"))).alias("te_min"),
    )
    bad_tv = agg.filter(F.col("tr_max") > F.col("va_min")).count()
    bad_vt = agg.filter(F.col("va_max") > F.col("te_min")).count()
    assert bad_tv == 0 and bad_vt == 0, f"time order violated tv={bad_tv} vt={bad_vt}"
    log("time order: OK")

    log("building small tables: user_part_counts / item_part_counts")
    user_part_counts = (
        split_all.groupBy("userId", "part").count()
        .persist(StorageLevel.MEMORY_AND_DISK)
    )
    user_part_counts.count()

    item_part_counts = (
        split_all.groupBy("movieId", "part").count()
        .persist(StorageLevel.MEMORY_AND_DISK)
    )
    item_part_counts.count()

    split_all.unpersist()

    log("profile")
    profile = {}
    for part in ("train", "valid", "test"):
        df_p = user_part_counts.where(F.col("part") == part)
        n_users = df_p.count()
        row = df_p.agg(
            F.avg("count").alias("avg"),
            F.expr("percentile_approx(count, 0.5)").alias("median"),
            F.min("count").alias("min"),
            F.max("count").alias("max"),
        ).first()
        profile[part] = {
            "n_users": n_users,
            "avg_records_per_user": float(row["avg"]) if row["avg"] is not None else 0.0,
            "median_records_per_user": float(row["median"]) if row["median"] is not None else 0.0,
            "min_records": int(row["min"]) if row["min"] is not None else 0,
            "max_records": int(row["max"]) if row["max"] is not None else 0,
        }

    hist_rows = (
        user_part_counts
        .groupBy("part", "count")
        .agg(F.count("*").alias("n_users"))
        .orderBy("part", F.col("count"))
        .collect()
    )
    profile_histogram = [
        {"part": r["part"],
         "records_per_user": int(r["count"]),
         "n_users": int(r["n_users"])}
        for r in hist_rows
    ]

    log("cold-start stats")
    user_parts = user_part_counts.groupBy("userId").agg(
        F.collect_set("part").alias("parts")
    ).collect()
    users_train = {r.userId for r in user_parts if "train" in r.parts}
    users_valid = {r.userId for r in user_parts if "valid" in r.parts}
    users_test = {r.userId for r in user_parts if "test" in r.parts}
    all_users = users_train | users_valid | users_test

    item_parts = item_part_counts.groupBy("movieId").agg(
        F.collect_set("part").alias("parts")
    ).collect()
    items_train = {r.movieId for r in item_parts if "train" in r.parts}
    items_valid = {r.movieId for r in item_parts if "valid" in r.parts}
    items_test = {r.movieId for r in item_parts if "test" in r.parts}
    all_items = items_train | items_valid | items_test

    user_part_counts.unpersist()
    item_part_counts.unpersist()

    stats = {
        "rows_source": n_source,
        "rows_train": n_train,
        "rows_valid": n_valid,
        "rows_test": n_test,
        "train_valid_overlap": overlap_tv,
        "valid_test_overlap": overlap_vt,
        "train_test_overlap": overlap_tt,
        "train_valid_time_violations": bad_tv,
        "valid_test_time_violations": bad_vt,
        "profile": profile,
        "profile_histogram": profile_histogram,
        "cold_start": {
            "users_total": len(all_users),
            "users_in_train": len(users_train),
            "users_with_valid": len(users_valid),
            "users_with_test": len(users_test),
            "users_without_valid": len(all_users - users_valid),
            "users_without_test": len(all_users - users_test),
            "users_cold_start_in_valid": len(users_valid - users_train),
            "users_cold_start_in_test": len(users_test - users_train),
            "share_users_cold_start_valid": len(users_valid - users_train) / max(1, len(users_valid)),
            "share_users_cold_start_test": len(users_test - users_train) / max(1, len(users_test)),
            "items_total": len(all_items),
            "items_in_train": len(items_train),
            "items_in_valid": len(items_valid),
            "items_in_test": len(items_test),
            "items_cold_start_in_valid": len(items_valid - items_train),
            "items_cold_start_in_test": len(items_test - items_train),
            "share_items_cold_start_valid": len(items_valid - items_train) / max(1, len(items_valid)),
            "share_items_cold_start_test": len(items_test - items_train) / max(1, len(items_test)),
        },
    }
    return stats, users_train, users_valid, users_test

def show_example_user(spark, out_dir, users_train, users_valid, users_test):
    candidates = list(users_train & users_valid & users_test)
    if not candidates:
        log("no user with all 3 parts (possible only on tiny sample)")
        return
    train = spark.read.parquet(os.path.join(out_dir, "train.parquet"))
    counts = (
        train.where(F.col("userId").isin(candidates[:2000]))
        .groupBy("userId").count().collect()
    )
    if not counts:
        return
    u = max(counts, key=lambda r: r["count"])["userId"]
    log(f"example user: {u}")
    for part in ("train", "valid", "test"):
        df = spark.read.parquet(os.path.join(out_dir, f"{part}.parquet"))
        log(f"[{part}] userId={u}")
        df.where(f"userId={u}").orderBy("timestamp", "movieId").show(5, truncate=False)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", default="configs/config.yaml")
    parser.add_argument("--ratings", default=None)
    parser.add_argument("--out_dir", default=None)
    parser.add_argument("--work_dir", default=None)
    parser.add_argument("--limit", type=int, default=None)
    parser.add_argument("--buckets", type=int, default=None)
    args = parser.parse_args()

    cfg = load_config(args.config)
    split_cfg = cfg.get("split", {})
    data_cfg = cfg.get("data", {})

    ratings_path = args.ratings or data_cfg.get("ratings", "data/ml-20m/ratings.csv")
    out_dir = args.out_dir or data_cfg.get("out_dir", "results")
    work_dir = args.work_dir or data_cfg.get("work_dir", "work")
    if args.buckets is not None:
        split_cfg["buckets"] = args.buckets

    os.makedirs(out_dir, exist_ok=True)
    os.makedirs(work_dir, exist_ok=True)

    spark = build_spark(
        "hw07_prepare",
        shuffle_partitions=str(split_cfg.get("shuffle_partitions", 256)),
    )
    spark.sparkContext.setLogLevel("WARN")

    dedup_path = materialize_dedup(spark, ratings_path, work_dir, limit=args.limit)
    split_path = materialize_split(spark, dedup_path, work_dir, split_cfg)
    write_final(spark, split_path, out_dir)

    stats, users_train, users_valid, users_test = compute_checks(
        spark, dedup_path, split_path
    )

    with open(os.path.join(out_dir, "split_stats.json"), "w") as f:
        json.dump(stats, f, indent=2)

    show_example_user(spark, out_dir, users_train, users_valid, users_test)

    log("DONE")
    print(json.dumps(stats, indent=2))
    spark.stop()


if __name__ == "__main__":
    main()
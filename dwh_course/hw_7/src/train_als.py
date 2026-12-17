import os
os.environ.setdefault(
    "PYSPARK_SUBMIT_ARGS",
    f"--driver-memory {os.getenv('SPARK_DRIVER_MEMORY', '4g')} pyspark-shell",
)

import argparse
import json
import math
import time
import yaml
from pyspark.sql import SparkSession
from pyspark.ml.recommendation import ALS

from als_utils import evaluate_on_part


def load_yaml(path):
    with open(path) as f:
        return yaml.safe_load(f)


def build_spark():
    return (
        SparkSession.builder
        .appName("hw07_train_als")
        .master(os.getenv("SPARK_MASTER", "local[3]"))
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "0.0.0.0")
        .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "4g"))
        .config("spark.sql.shuffle.partitions", "256")
        .config("spark.default.parallelism", "3")
        .config("spark.memory.fraction", "0.5")
        .config("spark.memory.storageFraction", "0.2")
        .config("spark.ui.enabled", "false")
        .config("spark.local.dir", "/tmp/spark")
        .config("spark.sql.adaptive.enabled", "true")
        .getOrCreate()
    )


def _key_for_best(rec):
    """
    Ключ сортировки для выбора лучшей конфигурации:
    1) P@10 (больше — лучше), NaN в конец;
    2) покрытие полных списков (больше — лучше);
    3) fit_seconds (меньше — лучше).
    """
    p = rec.get("p10_valid")
    p_key = -p if (p is not None and not math.isnan(p)) else float("inf")
    c = rec.get("list_coverage_valid")
    c_key = -c if (c is not None and not math.isnan(c)) else float("inf")
    t = rec.get("fit_seconds")
    t_key = t if (t is not None and not math.isnan(t)) else float("inf")
    return (p_key, c_key, t_key)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--plan", default="configs/als_plan.yaml")
    p.add_argument("--out_dir", default="results")
    p.add_argument("--train", default=None)
    p.add_argument("--valid", default=None)
    args = p.parse_args()

    plan = load_yaml(args.plan)
    out_dir = args.out_dir
    os.makedirs(out_dir, exist_ok=True)

    train_path = args.train or os.path.join(out_dir, "train.parquet")
    valid_path = args.valid or os.path.join(out_dir, "valid.parquet")

    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    train = spark.read.parquet(train_path).cache()
    valid = spark.read.parquet(valid_path).cache()
    train.count()
    valid.count()

    seed = int(plan["seed"])
    implicit_prefs = bool(plan["implicit_prefs"])
    nonnegative = bool(plan.get("nonnegative", True))
    cold_strategy = plan.get("cold_start_strategy", "drop")
    k = int(plan.get("top_k", 10))
    n_cand = int(plan.get("candidates_per_user", 30))
    min_rating = float(plan.get("valid_min_rating", 4.0))

    ranks = plan["grid"]["rank"]
    regs = plan["grid"]["regParam"]
    iters = plan["grid"]["maxIter"]
    refine_top_n = int(plan.get("maxiter_refine_top_n", 2))

    plan_record = {
        "seed": seed,
        "implicitPrefs": implicit_prefs,
        "nonnegative": nonnegative,
        "coldStartStrategy": cold_strategy,
        "top_k": k,
        "candidates_per_user": n_cand,
        "valid_min_rating": min_rating,
        "grid": {"rank": ranks, "regParam": regs, "maxIter": iters},
        "maxiter_refine_top_n": refine_top_n,
        "notes": "Plan fixed before any training. Test is NOT touched in this script.",
    }
    with open(os.path.join(out_dir, "als_plan.json"), "w") as f:
        json.dump(plan_record, f, indent=2)
    print(">>> plan saved to als_plan.json", flush=True)

    base_iter = min(iters)
    other_iters = [it for it in iters if it != base_iter]

    runs = []

    def run_one(rank, reg, max_iter):
        print(f"\n>>> fit ALS rank={rank} reg={reg} maxIter={max_iter}", flush=True)

        als = ALS(
            userCol="userId",
            itemCol="movieId",
            ratingCol="rating",
            coldStartStrategy=cold_strategy,
            implicitPrefs=implicit_prefs,
            nonnegative=nonnegative,
            rank=int(rank),
            maxIter=int(max_iter),
            regParam=float(reg),
            seed=seed,
        )

        t0 = time.time()
        model = als.fit(train)
        fit_s = time.time() - t0

        t0 = time.time()
        _ = model.transform(valid).count()
        transform_s = time.time() - t0

        metrics = evaluate_on_part(
            model, train, valid,
            k=k, n_candidates=n_cand, min_rating=min_rating,
        )

        n_user_factors = model.userFactors.count()
        n_item_factors = model.itemFactors.count()

        rec = {
            "rank": int(rank),
            "regParam": float(reg),
            "maxIter": int(max_iter),
            "seed": seed,
            "implicitPrefs": implicit_prefs,
            "nonnegative": nonnegative,
            "coldStartStrategy": cold_strategy,
            "fit_seconds": fit_s,
            "transform_seconds": transform_s,
            "rmse_valid": metrics["rmse"],
            "dropped_frac_valid": metrics["dropped_frac"],
            "p10_valid": metrics["p_at_k"],
            "r10_valid": metrics["r_at_k"],
            "map10_valid": metrics["map_at_k"],
            "user_coverage_valid": metrics["user_coverage"],
            "list_coverage_valid": metrics["list_coverage"],
            "n_users_eval": metrics["n_users_eval"],
            "n_users_with_rel": metrics["n_users_with_rel"],
            "n_pred_rows": metrics["n_pred_rows"],
            "n_total_rows": metrics["n_total_rows"],
            "n_user_factors": n_user_factors,
            "n_item_factors": n_item_factors,
        }
        print(
            f">>> done: P@10={rec['p10_valid']:.4f} "
            f"R@10={rec['r10_valid']:.4f} MAP@10={rec['map10_valid']:.4f} "
            f"RMSE={rec['rmse_valid']:.4f} fit={fit_s:.1f}s",
            flush=True,
        )
        return rec

    # Фаза A: maxIter = min(iters) для всех rank × regParam
    for r in ranks:
        for reg in regs:
            runs.append(run_one(r, reg, base_iter))

    # Фаза B: maxIter для лучших сочетаний rank/regParam
    if other_iters:
        best = sorted(runs, key=_key_for_best)[:refine_top_n]
        for other_it in other_iters:
            for b in best:
                runs.append(run_one(b["rank"], b["regParam"], other_it))

    with open(os.path.join(out_dir, "configuration.json"), "w") as f:
        json.dump(runs, f, indent=2)

    # CSV пишем через pandas, если он есть; иначе — стандартным csv
    try:
        import pandas as pd
        pd.DataFrame(runs).to_csv(os.path.join(out_dir, "raw_measurements.csv"), index=False)
    except Exception:
        import csv
        keys = list(runs[0].keys()) if runs else []
        with open(os.path.join(out_dir, "raw_measurements.csv"), "w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=keys)
            w.writeheader()
            w.writerows(runs)

    best_cfg = sorted(runs, key=_key_for_best)[0]
    with open(os.path.join(out_dir, "als_best_config.json"), "w") as f:
        json.dump(best_cfg, f, indent=2)
    print("\n>>> BEST CONFIG:", json.dumps(best_cfg, indent=2), flush=True)

    spark.stop()


if __name__ == "__main__":
    main()
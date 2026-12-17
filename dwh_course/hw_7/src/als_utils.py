from pyspark.sql import Window
from pyspark.sql import functions as F


def build_topk(model, train, k=10, n_candidates=30):
    raw = model.recommendForAllUsers(n_candidates)
    candidates = (
        raw.select("userId", F.explode("recommendations").alias("rec"))
           .select(
               "userId",
               F.col("rec.movieId").alias("movieId"),
               F.col("rec.rating").alias("score"),
           )
    )
    seen = train.select("userId", "movieId").distinct()
    fresh = candidates.join(seen, ["userId", "movieId"], "left_anti")

    w = Window.partitionBy("userId").orderBy(F.desc("score"), F.col("movieId").asc())
    topk = (
        fresh.withColumn("rank", F.row_number().over(w))
             .where(F.col("rank") <= k)
    )
    return topk


def evaluate_on_part(model, train, part_df, k=10, n_candidates=30, min_rating=4.0):
    pred = model.transform(part_df)
    n_total = part_df.count()
    n_pred = pred.count()
    dropped_frac = 1.0 - (n_pred / n_total) if n_total else 0.0
    rmse_row = pred.select(
        F.sqrt(F.avg((F.col("rating") - F.col("prediction")) ** 2)).alias("rmse")
    ).first()
    rmse = float(rmse_row["rmse"]) if rmse_row["rmse"] is not None else float("nan")

    topk = build_topk(model, train, k=k, n_candidates=n_candidates)

    relevant = (
        part_df.where(F.col("rating") >= min_rating)
               .select("userId", "movieId").distinct()
               .withColumn("is_rel", F.lit(1))
    )

    ranked = (
        topk.join(relevant, ["userId", "movieId"], "left")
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

    rel_per_user = (
        relevant.groupBy("userId").agg(F.count("*").alias("rel_u"))
    )

    all_users = part_df.select("userId").distinct()
    n_all_users = all_users.count()

    p_at_k_df = (
        all_users.join(per_user, "userId", "left")
                 .fillna({"hits": 0, "returned": 0, "ap_sum": 0.0})
                 .select((F.col("hits") / F.lit(float(k))).alias("p"))
    )
    p_at_k = float(p_at_k_df.agg(F.avg("p")).first()[0])

    joined_rel = (
        per_user.join(rel_per_user, "userId", "inner")
    )
    n_users_with_rel = joined_rel.count()

    r_at_k = float(
        joined_rel.select(F.avg(F.col("hits") / F.col("rel_u")).alias("r")).first()["r"]
    ) if n_users_with_rel else float("nan")

    map_k = float(
        joined_rel.select(
            F.avg(F.col("ap_sum") / F.least(F.col("rel_u"), F.lit(k)).cast("double")).alias("m")
        ).first()["m"]
    ) if n_users_with_rel else float("nan")

    user_coverage = float(per_user.count()) / n_all_users if n_all_users else 0.0
    full_lists = per_user.where(F.col("returned") == k).count()
    list_coverage = float(full_lists) / n_all_users if n_all_users else 0.0

    return {
        "rmse": rmse,
        "dropped_frac": dropped_frac,
        "p_at_k": p_at_k,
        "r_at_k": r_at_k,
        "map_at_k": map_k,
        "user_coverage": user_coverage,
        "list_coverage": list_coverage,
        "n_users_eval": n_all_users,
        "n_users_with_rel": n_users_with_rel,
        "n_pred_rows": n_pred,
        "n_total_rows": n_total,
    }
import pandas as pd
import json
import os
import sys
import random
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

def euclidean_dist(a, b):
    return sum((x - y) ** 2 for x, y in zip(a, b)) ** 0.5

def main():
    spark = SparkSession.builder \
        .appName("HW5_Silhouette") \
        .master("local[2]") \
        .config("spark.driver.memory", "4g") \
        .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    print("Loading control set (10,000 objects)...")
    df_control = spark.read.parquet("data/control_set_single.parquet") \
        .select("id", F.col("scaled_features").alias("features"))
    
    points_df = df_control.select("id", "features").collect()
    
    SAMPLE_SIZE = 2000
    random.seed(42)
    sampled_indices = random.sample(range(len(points_df)), SAMPLE_SIZE)
    
    points = [list(points_df[i].features) for i in sampled_indices]
    sampled_ids = [points_df[i].id for i in sampled_indices]

    print(f"Using a fixed subsample of {SAMPLE_SIZE} objects for Silhouette calculation.")

    results = []

    candidates = {
        "random": [4, 5],     
        "kmeans++": [5, 6]    
    }

    for init_mode in ["random", "kmeans++"]:
        print(f"\n=== Evaluating {init_mode.upper()} initialization ===")
        
        for k in candidates[init_mode]: 
            print(f"Calculating Silhouette for {init_mode}, k={k}...")
            
            exp_dir = f"results/experiments/elbow_{init_mode}_k{k}"
            
            if not os.path.exists(exp_dir):
                print(f"  -> Error: {exp_dir} not found. Skipping.")
                continue

            preds_df = spark.read.parquet(f"{exp_dir}/predictions.parquet") \
                .filter(F.col("id").isin(sampled_ids)) \
                .collect()
            preds = {row.id: row.cluster_id for row in preds_df}
            
            silhouette_scores = []
            cluster_sizes = {c: 0 for c in range(k)}
            for row_id in sampled_ids:
                cluster_sizes[preds[row_id]] += 1

            for i, pt in enumerate(points):
                original_id = sampled_ids[i]
                cid = preds[original_id]
                
                if cluster_sizes[cid] <= 1:
                    silhouette_scores.append(0.0)
                    continue
                    
                same_cluster = [p for j, p in enumerate(points) if preds[sampled_ids[j]] == cid and i != j]
                a = sum(euclidean_dist(pt, p) for p in same_cluster) / len(same_cluster)
                
                b = float('inf')
                for other_cid in range(k):
                    if other_cid == cid: continue
                    other_cluster = [p for j, p in enumerate(points) if preds[sampled_ids[j]] == other_cid]
                    if not other_cluster: continue
                    mean_dist = sum(euclidean_dist(pt, p) for p in other_cluster) / len(other_cluster)
                    b = min(b, mean_dist)
                    
                if a == 0 and b == 0:
                    s = 0.0
                else:
                    s = (b - a) / max(a, b)
                silhouette_scores.append(s)
                
            avg_silhouette = sum(silhouette_scores) / len(silhouette_scores)
            print(f"  -> Avg Silhouette: {avg_silhouette:.4f}")
            
            results.append({
                "init_mode": init_mode,
                "k": k,
                "silhouette": avg_silhouette
            })

    df_results = pd.DataFrame(results)
    os.makedirs("results", exist_ok=True)
    df_results.to_csv("results/silhouette_results.csv", index=False)
    print("\nSaved silhouette results to results/silhouette_results.csv")

    spark.stop()

if __name__ == "__main__":
    main()
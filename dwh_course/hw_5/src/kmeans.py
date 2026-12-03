import time
import json
import os
import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, LongType, IntegerType, DoubleType


def squared_distance(x, center):
    return sum((a - b) ** 2 for a, b in zip(x, center))

def nearest(x, centers):
    best_id = 0
    best_dist = squared_distance(x, centers[0])
    for cluster_id in range(1, len(centers)):
        dist = squared_distance(x, centers[cluster_id])
        if dist < best_dist:
            best_id, best_dist = cluster_id, dist
    return best_id, best_dist

def partition_stats(rows, centers):
    dim = len(centers[0])
    counts = [0] * len(centers)
    sums = [[0.0] * dim for _ in centers]
    costs = [0.0] * len(centers)
    
    for row in rows:
        x = list(row.features)
        cluster_id, dist = nearest(x, centers)
        counts[cluster_id] += 1
        costs[cluster_id] += dist
        for j, value in enumerate(x):
            sums[cluster_id][j] += value
            
    for cluster_id in range(len(centers)):
        yield cluster_id, (counts[cluster_id], sums[cluster_id], costs[cluster_id])

def merge_stats(a, b):
    count = a[0] + b[0]
    vector_sum = [x + y for x, y in zip(a[1], b[1])]
    return count, vector_sum, a[2] + b[2]

def assign_partition(rows, centers):
    for row in rows:
        x = list(row.features)
        cid, dist = nearest(x, centers)
        yield (int(row.id), int(cid), float(dist))

def init_random(df, k, seed):
    sample_rows = df.orderBy(F.rand(seed=seed)).limit(k).collect()
    return [list(row.features) for row in sample_rows]

def init_kmeans_plus_plus(df, k, seed):
    sample_rows = df.rdd.takeSample(False, min(10000, df.count()), seed)
    if not sample_rows:
        raise ValueError("Empty DataFrame for k-means++")
        
    sample_data = [list(row.features) for row in sample_rows]
    centers = [sample_data[0]]
    
    for _ in range(1, k):
        dists = []
        for x in sample_data:
            min_dist = min(squared_distance(x, c) for c in centers)
            dists.append(min_dist)
            
        total_dist = sum(dists)
        if total_dist == 0:
            centers.append(sample_data[0])
            continue
            
        probs = [d / total_dist for d in dists]
        
        import random
        r = random.random()
        cumulative = 0.0
        for i, p in enumerate(probs):
            cumulative += p
            if cumulative >= r:
                centers.append(sample_data[i])
                break
    return centers

def run_kmeans(df, k=5, max_iter=20, tol=0.001, init_mode="random", seed=42, save_dir="results"):
    df.cache()
    total_points = df.count()
    if total_points == 0:
        raise ValueError("Empty DataFrame passed to KMeans")
        
    print(f"Total points: {total_points}")
    print(f"Initializing centers using {init_mode} (seed={seed})...")
    
    if init_mode == "random":
        centers = init_random(df, k, seed)
    elif init_mode == "kmeans++":
        centers = init_kmeans_plus_plus(df, k, seed)
    else:
        raise ValueError(f"Unknown init_mode: {init_mode}")
        
    history = []
    os.makedirs(save_dir, exist_ok=True)
    points_rdd = df.rdd
    
    for iteration in range(max_iter):
        start_time = time.time()
        
        bc_centers = df.sparkSession.sparkContext.broadcast(centers)
        
        stats = (
            points_rdd
            .mapPartitions(lambda rows: partition_stats(rows, bc_centers.value))
            .reduceByKey(merge_stats)
            .collectAsMap()
        )
        bc_centers.destroy()
        
        new_centers = []
        wcss = 0.0
        total_count = 0
        
        for c in range(k):
            if c not in stats or stats[c][0] == 0:
                new_centers.append(centers[c])
                continue
            
            count, vec_sum, cost = stats[c]
            new_centers.append([val / count for val in vec_sum])
            wcss += cost
            total_count += count
            
        if total_count != total_points:
            raise ValueError(f"Data leak! Processed {total_count} out of {total_points}")
            
        shift = max(
            sum((new_centers[i][j] - centers[i][j])**2 for j in range(len(centers[i]))) ** 0.5
            for i in range(k)
        )
        
        elapsed = time.time() - start_time
        print(f"Iter {iteration}: WCSS={wcss:.4f}, Shift={shift:.6f}, Time={elapsed:.2f}s")
        
        history.append({
            "iteration": iteration,
            "WCSS": wcss,
            "center_shift": shift,
            "elapsed_seconds": elapsed
        })
        
        centers = new_centers
        if shift <= tol:
            print(f"Converged at iteration {iteration}")
            break
            
    print(f"Saving artifacts to {save_dir}...")
    with open(f"{save_dir}/centers.json", "w") as f:
        json.dump(centers, f, indent=4)
    pd.DataFrame(history).to_csv(f"{save_dir}/history.csv", index=False)
    
    bc_final = df.sparkSession.sparkContext.broadcast(centers)
    schema = StructType([
        StructField("id", LongType(), True),
        StructField("cluster_id", IntegerType(), True),
        StructField("distance", DoubleType(), True)
    ])
    
    preds = points_rdd.mapPartitions(lambda rows: assign_partition(rows, bc_final.value)).toDF(schema)
    preds.write.parquet(f"{save_dir}/predictions.parquet", mode="overwrite")
    bc_final.destroy()
    
    return centers, history

if __name__ == "__main__":
    spark = SparkSession.builder \
        .appName("HW5_MainRun") \
        .master("local[2]") \
        .config("spark.driver.memory", "4g") \
        .config("spark.executor.memory", "4g") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")

    data_path = "data/processed_data_single.parquet" 
    print(f"Loading data from {data_path}...")
    
    df_main = spark.read.parquet(data_path).select("id", F.col("scaled_features").alias("features"))
    
    run_kmeans(
        df=df_main, 
        k=5,
        max_iter=20,
        tol=0.001,
        init_mode="random", 
        seed=42,
        save_dir="results"
    )
    
    spark.stop()
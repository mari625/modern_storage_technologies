import time
import json
import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, LongType, IntegerType, DoubleType
import pandas as pd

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
    cost = a[2] + b[2]
    return count, vector_sum, cost

def run_kmeans(df, k=5, max_iter=20, tol=0.001):
    df.cache()
    total_points = df.count()
    
    if total_points == 0:
        raise ValueError("Empty DataFrame passed to KMeans")
        
    print(f"Total points: {total_points}")
    
    print("Initializing centers...")
    sample_rows = df.take(k) 
    while len(sample_rows) < k:
        sample_rows.append(sample_rows[0]) 
    centers = [list(row.features) for row in sample_rows]
    
    history = []
    os.makedirs("results", exist_ok=True)
    
    for iteration in range(max_iter):
        start_time = time.time()
        
        bc_centers = spark.sparkContext.broadcast(centers)
        
        stats = (
            df.rdd
            .mapPartitions(lambda rows: partition_stats(rows, bc_centers.value))
            .reduceByKey(merge_stats)
            .collectAsMap()
        )
        
        bc_centers.destroy()

        new_centers = []
        wcss = 0.0
        total_count_check = 0
        
        for c in range(k):
            if c not in stats or stats[c][0] == 0:
                new_centers.append(centers[c])
                continue
                
            count, vec_sum, cost = stats[c]
            new_centers.append([val / count for val in vec_sum])
            wcss += cost
            total_count_check += count
            
        if total_count_check != total_points:
            raise ValueError(f"Data leak! Processed {total_count_check} out of {total_points}")
            
        shift = max(
            squared_distance(new_centers[i], centers[i]) for i in range(k)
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
            print(f"Converged at iteration {iteration} with shift {shift:.6f}")
            break
            
    print("Saving artifacts...")
    
    with open("results/centers.json", "w") as f:
        json.dump(centers, f, indent=4)
        
    pd.DataFrame(history).to_csv("results/history.csv", index=False)
    
    bc_final_centers = spark.sparkContext.broadcast(centers)
    
    def assign_cluster(rows):
        for row in rows:
            x = list(row.features)
            cid, dist = nearest(x, bc_final_centers.value)
            yield (int(row.id), int(cid), float(dist))
        
    schema = StructType([
        StructField("id", LongType(), True),
        StructField("cluster_id", IntegerType(), True),
        StructField("distance", DoubleType(), True)
    ])
        
    predictions = df.rdd.mapPartitions(assign_cluster).toDF(schema)
    predictions.write.parquet("results/predictions.parquet", mode="overwrite")
    
    bc_final_centers.destroy()
    print("Done!")
    return centers, history

if __name__ == "__main__":
    spark = SparkSession.builder \
        .appName("HW5_DistributedKMeans") \
        .master("local[2]") \
        .config("spark.driver.memory", "4g") \
        .config("spark.executor.memory", "4g") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")

    print("Loading data from data/processed_data_single.parquet...")
    df_main = spark.read.parquet("data/processed_data_single.parquet").select("id", F.col("scaled_features").alias("features"))
    
    run_kmeans(
        df=df_main, 
        k=5,
        max_iter=15,
        tol=0.001
    )
    
    spark.stop()
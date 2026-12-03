import time
import pandas as pd
import json
import os
import sys
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from kmeans import run_kmeans

def get_peak_memory(spark):
    try:
        status = spark.sparkContext._jsc.sc().getExecutorMemoryStatus()
        iterator = status.iterator()
        peak_mem_bytes = 0
        while iterator.hasNext():
            entry = iterator.next()
            max_mem = entry._2()._1()
            if max_mem > peak_mem_bytes:
                peak_mem_bytes = max_mem
        return peak_mem_bytes / (1024 * 1024)
    except Exception as e:
        print(f"Warning: Could not read memory: {e}")
        return 0.0

def main():
    spark = SparkSession.builder \
        .appName("HW5_MLlib_Compare_10k") \
        .master("local[2]") \
        .config("spark.driver.memory", "4g") \
        .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    spark.sparkContext.addPyFile(os.path.join(os.path.dirname(os.path.abspath(__file__)), "kmeans.py"))

    K = 5
    MAX_ITER = 15
    TOL = 0.001
    
    print("--- Preparing Data (10k control set) ---")
    start_prep = time.time()
    df = spark.read.parquet("data/control_set_single.parquet") \
        .select("id", F.col("scaled_features").alias("features"))
    
    df.cache()
    df.count() 
    prep_time = time.time() - start_prep
    print(f"Data Prep Time: {prep_time:.4f}s")

    results = []

    print("\n--- Running Custom PySpark K-Means ---")
    for i in range(4):
        is_warmup = (i == 0)
        print(f"Custom Run {i+1} {'(Warm-up)' if is_warmup else ''}")
        
        start_train = time.time()
        
        centers, history = run_kmeans(
            df, k=K, max_iter=MAX_ITER, tol=TOL, 
            init_mode="kmeans++", seed=42, 
            save_dir="results/mllib_compare_custom"
        )
        
        train_time = time.time() - start_train
        
        start_assign = time.time()
        assign_time = 0.0
        
        wcss = history[-1]["WCSS"]
        peak_mem = get_peak_memory(spark)
        
        if not is_warmup:
            results.append({
                "Implementation": "Custom PySpark",
                "N": df.count(),
                "d": 10,
                "k": K,
                "Partitions": df.rdd.getNumPartitions(),
                "Iterations": len(history),
                "WCSS": wcss,
                "Silhouette": 0.0,
                "Train_Time_sec": train_time,
                "Assign_Time_sec": assign_time,
                "Prep_Time_sec": prep_time,
                "Peak_Mem_MB": peak_mem
            })

    print("\n--- Running Spark MLlib K-Means ---")
    for i in range(4):
        is_warmup = (i == 0)
        current_seed = 42 + i 
        print(f"MLlib Run {i+1} {'(Warm-up)' if is_warmup else ''} (Seed {current_seed})")
        
        kmeans = KMeans(featuresCol="features", k=K, seed=current_seed, maxIter=MAX_ITER, tol=TOL)
        
        start_train = time.time()
        model = kmeans.fit(df)
        train_time = time.time() - start_train
        
        start_assign = time.time()
        predictions = model.transform(df)
        predictions.count()
        assign_time = time.time() - start_assign
        
        wcss = model.summary.trainingCost
        peak_mem = get_peak_memory(spark)
        
        if not is_warmup:
            results.append({
                "Implementation": "Spark MLlib",
                "N": df.count(),
                "d": 10,
                "k": K,
                "Partitions": df.rdd.getNumPartitions(),
                "Iterations": MAX_ITER,
                "WCSS": wcss,
                "Silhouette": 0.0,
                "Train_Time_sec": train_time,
                "Assign_Time_sec": assign_time,
                "Prep_Time_sec": prep_time,
                "Peak_Mem_MB": peak_mem
            })

    print("\n--- Calculating Silhouette (Using the exact same 10k set) ---")
    kmeans_ctrl = KMeans(featuresCol="features", k=K, seed=42)
    model_ctrl = kmeans_ctrl.fit(df)
    preds_ctrl = model_ctrl.transform(df)
    evaluator = ClusteringEvaluator(featuresCol="features", metricName="silhouette")
    sil_score = evaluator.evaluate(preds_ctrl)
    
    for r in results:
        r["Silhouette"] = sil_score

    df_results = pd.DataFrame(results)
    summary = df_results.groupby("Implementation").mean(numeric_only=True).reset_index()
    summary.drop(columns=["N", "d", "k", "Partitions"], inplace=True)
    
    os.makedirs("results", exist_ok=True)
    df_results.to_csv("results/raw_measurements.csv", index=False)
    summary.to_csv("results/summary_measurements.csv", index=False)
    
    print("\n=== FINAL SUMMARY (10k dataset) ===")
    print(summary.to_string(index=False))
    print("\nSaved to results/summary_measurements.csv")

    spark.stop()

if __name__ == "__main__":
    main()
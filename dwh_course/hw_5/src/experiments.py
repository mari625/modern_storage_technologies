import time
import pandas as pd
import json
import os
import sys
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from kmeans import run_kmeans

def main():
    spark = SparkSession.builder \
        .appName("HW5_Experiments_Small") \
        .master("local[2]") \
        .config("spark.driver.memory", "4g") \
        .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    spark.sparkContext.addPyFile(os.path.join(os.path.dirname(__file__), "kmeans.py"))

    print("Loading control set (10,000 objects)...")
    df = spark.read.parquet("data/control_set_single.parquet") \
        .select("id", F.col("scaled_features").alias("features"))
    
    df.cache()
    df.count() 

    results = []
    
    print("\n--- Running Initialization Comparison ---")
    for init_mode in ["random", "kmeans++"]:
        for seed in [1, 2, 3, 4, 5]:
            print(f"Running {init_mode} with seed {seed}...")
            start = time.time()
            
            out_dir = f"results/experiments/init_{init_mode}_k5_seed{seed}"
            
            centers, history = run_kmeans(
                df, k=5, max_iter=15, tol=0.001, 
                init_mode=init_mode, seed=seed, save_dir=out_dir
            )
            
            elapsed = time.time() - start
            final_wcss = history[-1]["WCSS"]
            num_iters = len(history)
            
            results.append({
                "experiment": "init_compare",
                "init_mode": init_mode,
                "seed": seed,
                "k": 5,
                "wcss": final_wcss,
                "iterations": num_iters,
                "time_sec": elapsed
            })

    print("\n--- Running Elbow Curve (k=3 to 8) for BOTH initializations ---")
    for init_mode in ["random", "kmeans++"]:
        for k in [3, 4, 5, 6, 7, 8]:
            print(f"Running {init_mode} with k={k}...")
            start = time.time()
            
            out_dir = f"results/experiments/elbow_{init_mode}_k{k}"
            
            centers, history = run_kmeans(
                df, k=k, max_iter=15, tol=0.001, 
                init_mode=init_mode, seed=42, save_dir=out_dir
            )
            
            elapsed = time.time() - start
            final_wcss = history[-1]["WCSS"]
            num_iters = len(history)
            
            results.append({
                "experiment": "elbow_curve",
                "init_mode": init_mode,
                "seed": 42,
                "k": k,
                "wcss": final_wcss,
                "iterations": num_iters,
                "time_sec": elapsed
            })

    df_results = pd.DataFrame(results)
    os.makedirs("results", exist_ok=True)
    df_results.to_csv("results/experiments_data.csv", index=False)
    print("\nSaved experiments summary to results/experiments_data.csv")

    spark.stop()

if __name__ == "__main__":
    main()
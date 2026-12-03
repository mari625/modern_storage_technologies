import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, LongType, DoubleType
from pyspark.ml.linalg import Vectors, VectorUDT
import sys
import os
import math

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))
import src.kmeans as kmeans_module
from src.kmeans import run_kmeans, nearest

@pytest.fixture(scope="session")
def spark():
    spark = SparkSession.builder \
        .master("local[2]") \
        .appName("KMeansTests") \
        .config("spark.driver.memory", "2g") \
        .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    kmeans_module.spark = spark 
    yield spark
    spark.stop()

def create_test_df(spark, data):
    schema = StructType([
        StructField("id", LongType(), True),
        StructField("features", VectorUDT(), True)
    ])
    rows = [(i, Vectors.dense(row)) for i, row in enumerate(data)]
    return spark.createDataFrame(rows, schema)

def test_one_cluster(spark):
    data = [[1.0, 1.0]] * 10
    df = create_test_df(spark, data)
    run_kmeans(df, k=1, max_iter=5)
    preds = spark.read.parquet("results/predictions.parquet")
    
    assert preds.count() == 10
    assert preds.filter("cluster_id != 0").count() == 0
    assert preds.filter("distance != 0.0").count() == 0

def test_two_clusters(spark):
    data = [[0.0, 0.0], [0.1, 0.1], [10.0, 10.0], [10.1, 10.1]]
    df = create_test_df(spark, data)
    run_kmeans(df, k=2, max_iter=10)
    preds = spark.read.parquet("results/predictions.parquet")
    
    assert preds.select("cluster_id").distinct().count() == 2
    assert preds.groupBy("cluster_id").count().filter("count != 2").count() == 0

def test_identical_points(spark):
    data = [[5.0, 5.0]] * 20
    df = create_test_df(spark, data)
    run_kmeans(df, k=3, max_iter=5)
    preds = spark.read.parquet("results/predictions.parquet")
    
    assert preds.count() == 20
    assert preds.select("cluster_id").distinct().count() == 1

def test_empty_input(spark):
    data = []
    df = create_test_df(spark, data)
    with pytest.raises(Exception) as e:
        run_kmeans(df, k=2, max_iter=5)
    assert "Empty DataFrame" in str(e.value)

def test_empty_cluster(spark):
    data = [[0.0, 0.0]] * 10
    df = create_test_df(spark, data)
    run_kmeans(df, k=5, max_iter=5)
    preds = spark.read.parquet("results/predictions.parquet")
    
    assert preds.select("cluster_id").distinct().count() == 1

def test_nan_values(spark):
    data = [[1.0, 1.0], [float('nan'), 2.0]]
    df = create_test_df(spark, data)
    run_kmeans(df, k=1, max_iter=5)
    preds = spark.read.parquet("results/predictions.parquet")
    
    assert preds.filter("isnan(distance)").count() >= 1

def test_local_vs_distributed(spark):
    data = [[0.0, 0.0], [1.0, 1.0], [10.0, 10.0], [11.0, 11.0]]
    
    local_centers = [[0.0, 0.0], [10.0, 10.0]]
    for _ in range(3):
        clusters = {0: [], 1: []}
        for pt in data:
            cid, _ = nearest(pt, local_centers)
            clusters[cid].append(pt)
        for cid in range(2):
            if clusters[cid]:
                local_centers[cid] = [sum(x)/len(x) for x in zip(*clusters[cid])]
                
    df = create_test_df(spark, data)
    dist_centers, _ = run_kmeans(df, k=2, max_iter=3)
    
    local_sorted = sorted([[round(val, 4) for val in c] for c in local_centers])
    dist_sorted = sorted([[round(val, 4) for val in c] for c in dist_centers])
    
    for i in range(2):
        for j in range(2):
            assert abs(local_sorted[i][j] - dist_sorted[i][j]) < 1e-4

def test_reproducibility(spark):
    data = [[1.0, 2.0], [1.1, 2.1], [5.0, 5.0], [5.1, 5.1]]
    df = create_test_df(spark, data)
    
    df_sorted = df.orderBy("id")
    
    run_kmeans(df_sorted, k=2, max_iter=10)
    preds1 = [tuple(row) for row in spark.read.parquet("results/predictions.parquet").orderBy("id").collect()]
    
    run_kmeans(df_sorted, k=2, max_iter=10)
    preds2 = [tuple(row) for row in spark.read.parquet("results/predictions.parquet").orderBy("id").collect()]
    
    assert preds1 == preds2
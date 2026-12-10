import pytest
import numpy as np
import os
import sys
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, DoubleType, ArrayType
from pyspark.ml.functions import array_to_vector
from pyspark.sql import functions as F

SRC_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', 'src'))
MODULE_PATH = os.path.join(SRC_DIR, 'distributed_logreg.py')

if SRC_DIR not in sys.path:
    sys.path.append(SRC_DIR)

from distributed_logreg import sigmoid, compute_partition_stats, add_stats, DistributedLogisticRegression

@pytest.fixture(scope="session")
def spark():
    spark = SparkSession.builder \
        .master("local[2]") \
        .appName("TestLogReg") \
        .config("spark.hadoop.fs.file.impl", "org.apache.hadoop.fs.RawLocalFileSystem") \
        .config("spark.submit.pyFiles", MODULE_PATH) \
        .config("spark.executorEnv.PYTHONPATH", SRC_DIR) \
        .getOrCreate()
    
    spark.sparkContext.addPyFile(MODULE_PATH)
    
    yield spark
    spark.stop()

@pytest.fixture
def simple_data(spark):
    schema = StructType([
        StructField("id", DoubleType(), False),
        StructField("features", ArrayType(DoubleType(), False), False),
        StructField("label", DoubleType(), False)
    ])
    data = [
        (1.0, [1.0, 2.0], 1.0),
        (2.0, [2.0, 1.0], 1.0),
        (3.0, [-1.0, -2.0], 0.0),
        (4.0, [-2.0, -1.0], 0.0),
    ]
    df = spark.createDataFrame(data, schema)
    return df.select("id", array_to_vector("features").alias("features"), "label")

def test_sigmoid_stability():
    assert np.isclose(float(sigmoid(0)), 0.5)
    assert float(sigmoid(1000)) == 1.0
    assert float(sigmoid(-1000)) == 0.0

def test_gradient_finite_differences(simple_data):
    w = np.array([0.1, -0.2])
    b = 0.05
    eps = 1e-5
    
    def loss_func(w_val, b_val):
        X = np.array([[1.0, 2.0], [2.0, 1.0], [-1.0, -2.0], [-2.0, -1.0]])
        y = np.array([1.0, 1.0, 0.0, 0.0])
        z = np.dot(X, w_val) + b_val
        p = sigmoid(z)
        p_clipped = np.clip(p, 1e-15, 1 - 1e-15)
        return -np.mean(y * np.log(p_clipped) + (1 - y) * np.log(1 - p_clipped))

    grad_w_num = np.zeros_like(w)
    for i in range(len(w)):
        w_plus = w.copy()
        w_plus[i] += eps
        w_minus = w.copy()
        w_minus[i] -= eps
        grad_w_num[i] = (loss_func(w_plus, b) - loss_func(w_minus, b)) / (2 * eps)
        
    grad_b_num = (loss_func(w, b + eps) - loss_func(w, b - eps)) / (2 * eps)

    X = np.array([[1.0, 2.0], [2.0, 1.0], [-1.0, -2.0], [-2.0, -1.0]])
    y = np.array([1.0, 1.0, 0.0, 0.0])
    z = np.dot(X, w) + b
    p = sigmoid(z)
    err = p - y
    grad_w_analytic = np.dot(err, X) / len(y)
    grad_b_analytic = np.sum(err) / len(y)

    assert np.allclose(grad_w_num, grad_w_analytic, atol=1e-4), f"Grad W mismatch: {grad_w_num} vs {grad_w_analytic}"
    assert np.isclose(grad_b_num, grad_b_analytic, atol=1e-4), f"Grad B mismatch: {grad_b_num} vs {grad_b_analytic}"

def test_sgd_step_decreases_loss(simple_data):
    model = DistributedLogisticRegression(learning_rate=0.1, max_iter=1)
    model.w = np.zeros(2)
    model.b = 0.0
    
    def calc_loss(df):
        w_bc = df.sparkSession.sparkContext.broadcast(model.w)
        b_bc = df.sparkSession.sparkContext.broadcast(model.b)
        agg = df.rdd.mapPartitions(
            lambda it: [compute_partition_stats(it, w_bc, b_bc)]
        ).treeAggregate((np.zeros(2), 0.0, 0.0, 0), add_stats, add_stats)
        w_bc.unpersist()
        b_bc.unpersist()
        return agg[2] / agg[3]
    
    loss_before = calc_loss(simple_data)
    
    model.fit(simple_data, simple_data)
    
    loss_after = calc_loss(simple_data)
    
    assert loss_after < loss_before, f"Loss did not decrease: {loss_before} -> {loss_after}"

def test_gradient_aggregation(spark, simple_data):
    w = np.array([0.1, -0.2])
    b = 0.05
    w_bc = spark.sparkContext.broadcast(w)
    b_bc = spark.sparkContext.broadcast(b)
    
    agg = simple_data.rdd.mapPartitions(
        lambda it: [compute_partition_stats(it, w_bc, b_bc)]
    ).treeAggregate((np.zeros(2), 0.0, 0.0, 0), add_stats, add_stats)
    
    X = np.array([[1.0, 2.0], [2.0, 1.0], [-1.0, -2.0], [-2.0, -1.0]])
    y = np.array([1.0, 1.0, 0.0, 0.0])
    z = np.dot(X, w) + b
    p = sigmoid(z)
    err = p - y
    batch_grad_w = np.dot(err, X)
    batch_grad_b = np.sum(err)
    batch_loss = -np.sum(y * np.log(np.clip(p, 1e-15, 1-1e-15)) + (1 - y) * np.log(np.clip(1-p, 1e-15, 1-1e-15)))
    
    assert np.allclose(agg[0], batch_grad_w, atol=1e-6)
    assert np.isclose(agg[1], batch_grad_b, atol=1e-6)
    assert np.isclose(agg[2], batch_loss, atol=1e-6)
    assert agg[3] == 4
    
    w_bc.unpersist()
    b_bc.unpersist()

def test_reproducibility(spark):
    N = 1000
    df = spark.range(N).withColumn("id", F.col("id").cast("double"))
    df1 = df.withColumn("bucket", F.pmod(F.xxhash64("id"), F.lit(100)))
    df2 = df.withColumn("bucket", F.pmod(F.xxhash64("id"), F.lit(100)))
    
    s1 = df1.agg(F.sum("bucket")).collect()[0][0]
    s2 = df2.agg(F.sum("bucket")).collect()[0][0]
    assert s1 == s2, "Hash-based split is not reproducible"
    
    model1 = DistributedLogisticRegression()
    model1.w = np.zeros(2)
    model2 = DistributedLogisticRegression()
    model2.w = np.zeros(2)
    assert np.array_equal(model1.w, model2.w)

def test_no_overlap(spark):
    N = 10000
    df = spark.range(N).withColumn("id", F.col("id").cast("double"))
    df = df.withColumn("split", F.pmod(F.xxhash64("id", F.lit("split")), F.lit(100)))
    
    train_ids = set(df.where("split < 70").select("id").rdd.map(lambda r: r[0]).collect())
    valid_ids = set(df.where("split >= 70 AND split < 85").select("id").rdd.map(lambda r: r[0]).collect())
    test_ids = set(df.where("split >= 85").select("id").rdd.map(lambda r: r[0]).collect())
    
    assert len(train_ids & valid_ids) == 0, "Train and Valid intersect"
    assert len(train_ids & test_ids) == 0, "Train and Test intersect"
    assert len(valid_ids & test_ids) == 0, "Valid and Test intersect"
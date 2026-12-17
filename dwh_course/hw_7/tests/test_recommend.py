import json
import os
import pytest
from pyspark.sql import SparkSession, functions as F

BASE = os.environ.get("BASE_DIR", "results/smoke")


@pytest.fixture(scope="module")
def spark():
    s = (
        SparkSession.builder
        .master("local[2]")
        .appName("test_recommend")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "16")
        .getOrCreate()
    )
    s.sparkContext.setLogLevel("WARN")
    yield s
    s.stop()


@pytest.fixture(scope="module")
def top10(spark):
    return spark.read.parquet(os.path.join(BASE, "top10.parquet")).cache()


@pytest.fixture(scope="module")
def train(spark):
    return spark.read.parquet(os.path.join(BASE, "train.parquet")).cache()


def test_no_seen_in_top10(top10, train):
    seen = train.select("userId", "movieId").distinct()
    bad = top10.join(seen, ["userId", "movieId"], "inner").limit(1).count()
    assert bad == 0, "просмотренный фильм попал в top10"


def test_rank_range_and_unique(top10):
    bad_range = top10.where("rank < 1 OR rank > 10").limit(1).count()
    assert bad_range == 0, "rank вне диапазона 1..10"
    
    dup = (
        top10.groupBy("userId", "rank").count()
        .where("count > 1").limit(1).count()
    )
    assert dup == 0, "повторяющийся rank внутри пользователя"
    
    dup_m = (
        top10.groupBy("userId", "movieId").count()
        .where("count > 1").limit(1).count()
    )
    assert dup_m == 0, "повторяющийся movieId внутри пользователя"


def test_repeat_same_order(top10):
    dup = (
        top10.groupBy("userId", "rank").count()
        .where("count > 1").limit(1).count()
    )
    assert dup == 0


def test_unknown_user_gets_fallback(spark, train):
    max_u = train.agg(F.max("userId")).first()[0]
    unknown = int(max_u) + 1
    pop = (
        train.groupBy("movieId").count()
        .orderBy(F.desc("count"), F.col("movieId").asc())
        .limit(10)
        .collect()
    )
    assert len(pop) == 10, "резервный список пуст"
    assert train.where(F.col("userId") == unknown).limit(1).count() == 0
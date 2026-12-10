import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.ml.feature import VectorAssembler

def main():
    spark = SparkSession.builder \
        .master("spark://spark-master:7077") \
        .appName("GenData") \
        .config("spark.driver.memory", "2g") \
        .config("spark.executor.memory", "1g") \
        .config("spark.hadoop.fs.file.impl", "org.apache.hadoop.fs.RawLocalFileSystem") \
        .getOrCreate()

    N = 10_000_000
    base = spark.range(N).repartition(16)

    def unit_hash(name):
        return F.pmod(F.xxhash64("id", F.lit(name)), F.lit(1_000_000)) / F.lit(1_000_000.0)

    data = base
    for name in ["x1", "x2", "x3", "x4", "x5", "noise"]:
        data = data.withColumn(name, unit_hash(name))
    
    score = 2*F.col("x1") - 1.3*F.col("x2") + F.sin(6*F.col("x3"))
    score += 0.8*F.col("x4")*F.col("x5") + 0.4*(F.col("noise") - 0.5)
    data = data.withColumn("label", (score > 0.7).cast("double"))

    assembler = VectorAssembler(
        inputCols=["x1", "x2", "x3", "x4", "x5"], outputCol="features"
    )
    ready = assembler.transform(data).select("id", "features", "label")

    bucket = F.pmod(F.xxhash64("id", F.lit("split")), F.lit(100))
    ready = ready.withColumn("split", bucket)

    train = ready.where("split < 70").drop("split")
    valid = ready.where("split >= 70 AND split < 85").drop("split")
    test = ready.where("split >= 85").drop("split")

    os.makedirs("/opt/data", exist_ok=True)
    
    train.write.mode("overwrite").parquet("/opt/data/train.parquet")
    valid.write.mode("overwrite").parquet("/opt/data/valid.parquet")
    test.write.mode("overwrite").parquet("/opt/data/test.parquet")

    print("Data generation complete.")
    spark.stop()

if __name__ == "__main__":
    main()
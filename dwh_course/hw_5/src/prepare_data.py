from pyspark.sql import SparkSession
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.sql import functions as F
import json
import os

spark = SparkSession.builder \
    .appName("HW5_DataPrep") \
    .master("local[2]") \
    .config("spark.driver.memory", "4g") \
    .config("spark.executor.memory", "4g") \
    .getOrCreate()

os.makedirs("results", exist_ok=True)

df = spark.read.parquet("data/raw_data.parquet")
feature_cols = [f'feature_{i}' for i in range(10)]

df = df.dropna(subset=feature_cols)

percentiles = df.approxQuantile(feature_cols, [0.01, 0.99], 0.01)
for i, col_name in enumerate(feature_cols):
    lower_bound, upper_bound = percentiles[i]
    df = df.withColumn(col_name, 
                       F.when(F.col(col_name) < lower_bound, lower_bound)
                        .when(F.col(col_name) > upper_bound, upper_bound)
                        .otherwise(F.col(col_name)))

assembler = VectorAssembler(inputCols=feature_cols, outputCol="features")
df_assembled = assembler.transform(df)

scaler = StandardScaler(inputCol="features", outputCol="scaled_features", withStd=True, withMean=True)
scaler_model = scaler.fit(df_assembled)
df_scaled = scaler_model.transform(df_assembled)

row_count = df_scaled.count()
num_partitions = df_scaled.rdd.getNumPartitions()

stats_df = df_scaled.select(feature_cols).describe().toPandas()
feature_stats = stats_df.to_dict(orient="records")

profile = {
    "row_count": row_count,
    "num_features": len(feature_cols),
    "num_partitions": num_partitions,
    "feature_stats": feature_stats
}

with open("results/data_profile.json", "w") as f:
    json.dump(profile, f, indent=4)
print("Profile saved to results/data_profile.json")

control_raw = spark.read.parquet("data/control_set_raw.parquet")
control_assembled = assembler.transform(control_raw)
control_scaled = scaler_model.transform(control_assembled)

control_final = control_scaled.select("id", "scaled_features").coalesce(1)
control_final.write.parquet("data/control_set_single.parquet", mode="overwrite")
print("Control set scaled and saved to data/control_set_single.parquet")

df_final = df_scaled.select("id", "scaled_features").coalesce(1)
df_final.write.parquet("data/processed_data_single.parquet", mode="overwrite")
print("Main dataset saved to data/processed_data_single.parquet")

spark.stop()
import os
os.environ.setdefault(
    "PYSPARK_SUBMIT_ARGS",
    f"--driver-memory {os.getenv('SPARK_DRIVER_MEMORY', '3g')} pyspark-shell",
)

import argparse
import json
from pyspark.sql import SparkSession


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--dir", default="results/smoke")
    p.add_argument("--first", default="top10_first.parquet")
    p.add_argument("--second", default="top10.parquet")
    p.add_argument("--out", default="repeat_run_check.json")
    args = p.parse_args()

    first_path = os.path.join(args.dir, args.first)
    second_path = os.path.join(args.dir, args.second)
    out_path = os.path.join(args.dir, args.out)

    spark = (
        SparkSession.builder
        .master("local[2]")
        .appName("compare_top10")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "16")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    df1 = spark.read.parquet(first_path)
    df2 = spark.read.parquet(second_path)

    schema_equal = df1.schema == df2.schema

    only_in_first = df1.exceptAll(df2).count()
    only_in_second = df2.exceptAll(df1).count()

    total_diff = only_in_first + only_in_second

    result = {
        "first": first_path,
        "second": second_path,
        "schema_equal": schema_equal,
        "n_rows_first": df1.count(),
        "n_rows_second": df2.count(),
        "only_in_first": only_in_first,
        "only_in_second": only_in_second,
        "total_diff": total_diff,
        "identical": bool(schema_equal and total_diff == 0),
    }

    with open(out_path, "w") as f:
        json.dump(result, f, indent=2)

    print(json.dumps(result, indent=2), flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
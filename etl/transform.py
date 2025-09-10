import argparse
import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def main(input_path, output_path, fmt, sample, partition_by):
    spark = SparkSession.builder.appName("ETL Pipeline").getOrCreate()

    # 读取数据
    df = spark.read.format(fmt).option("header", "true").load(input_path)

    # 样本数据（调试用）
    if sample:
        df = df.limit(sample)

    # 简单转换：选取部分列并添加新列
    df = df.withColumnRenamed(df.columns[0], "first_col")
    df = df.withColumn("processed_at", F.current_timestamp())

    # 写入数据
    df.write.mode("overwrite").partitionBy(partition_by).parquet(output_path)

    spark.stop()

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", required=True)
    parser.add_argument("--format", default="csv")
    parser.add_argument("--output", required=True)
    parser.add_argument("--sample", type=int, default=None)
    parser.add_argument("--partition-by", default=None)
    args = parser.parse_args()

    main(args.input, args.output, args.format, args.sample, args.partition_by)

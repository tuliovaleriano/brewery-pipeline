import os
from pyspark.sql import SparkSession, functions as F


def build_spark():
    endpoint = os.environ["MINIO_ENDPOINT"]
    access_key = os.environ["MINIO_ACCESS_KEY"]
    secret_key = os.environ["MINIO_SECRET_KEY"]

    return (
        SparkSession.builder.appName("dq-check-gold-openbrewery")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.hadoop.fs.s3a.endpoint", endpoint)
        .config("spark.hadoop.fs.s3a.access.key", access_key)
        .config("spark.hadoop.fs.s3a.secret.key", secret_key)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .getOrCreate()
    )


def main():
    bucket = os.environ["MINIO_BUCKET"]
    gold_path = f"s3a://{bucket}/gold/openbrewery/breweries_by_type_location"

    spark = build_spark()
    df = spark.read.parquet(gold_path)

    total = df.count()
    bad_counts = df.filter((F.col("brewery_count").isNull()) | (F.col("brewery_count") < 1)).count()

    print(f"[DQ GOLD] total_rows={total}")
    print(f"[DQ GOLD] bad_brewery_count_rows={bad_counts}")

    if total <= 0:
        raise RuntimeError("[DQ GOLD] FAIL: gold is empty (count=0)")
    if bad_counts > 0:
        raise RuntimeError(f"[DQ GOLD] FAIL: brewery_count has {bad_counts} invalid row(s)")

    print("[DQ GOLD] PASS ✅")
    spark.stop()


if __name__ == "__main__":
    main()
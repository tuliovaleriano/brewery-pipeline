import os
from pyspark.sql import SparkSession, functions as F


def build_spark():
    endpoint = os.environ["MINIO_ENDPOINT"]
    access_key = os.environ["MINIO_ACCESS_KEY"]
    secret_key = os.environ["MINIO_SECRET_KEY"]

    return (
        SparkSession.builder.appName("dq-check-silver-openbrewery")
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
    silver_path = f"s3a://{bucket}/silver/openbrewery/breweries"

    spark = build_spark()
    df = spark.read.parquet(silver_path)

    total = df.count()
    null_ids = df.filter(F.col("brewery_id").isNull()).count()

    print(f"[DQ SILVER] total_rows={total}")
    print(f"[DQ SILVER] null_brewery_id_rows={null_ids}")

    if total <= 0:
        raise RuntimeError("[DQ SILVER] FAIL: silver is empty (count=0)")
    if null_ids > 0:
        raise RuntimeError(f"[DQ SILVER] FAIL: brewery_id has {null_ids} null(s)")

    print("[DQ SILVER] PASS ✅")
    spark.stop()


if __name__ == "__main__":
    main()
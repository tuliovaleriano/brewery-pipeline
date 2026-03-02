import os
from pyspark.sql import SparkSession, functions as F


def build_spark():
    endpoint = os.environ["MINIO_ENDPOINT"]
    access_key = os.environ["MINIO_ACCESS_KEY"]
    secret_key = os.environ["MINIO_SECRET_KEY"]

    return (
        SparkSession.builder.appName("silver-to-gold-openbrewery")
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
    gold_path = f"s3a://{bucket}/gold/openbrewery/breweries_by_type_location"

    spark = build_spark()

    silver = spark.read.parquet(silver_path)

    gold = (
        silver.groupBy("country", "state", "city", "brewery_type")
        .agg(F.countDistinct("brewery_id").alias("brewery_count"))
    )

    gold.write.mode("overwrite").parquet(gold_path)

    print(f"✅ Wrote GOLD parquet to: {gold_path}")
    spark.stop()


if __name__ == "__main__":
    main()
import os

from pyspark.sql import SparkSession, functions as F, types as T


def build_spark():
    # Configs S3A para MinIO
    endpoint = os.environ["MINIO_ENDPOINT"]  # ex: http://minio:9000 (no compose)
    access_key = os.environ["MINIO_ACCESS_KEY"]
    secret_key = os.environ["MINIO_SECRET_KEY"]

    spark = (
        SparkSession.builder.appName("bronze-to-silver-openbrewery")
        .config("spark.sql.shuffle.partitions", "8")
        # S3A / MinIO
        .config("spark.hadoop.fs.s3a.endpoint", endpoint)
        .config("spark.hadoop.fs.s3a.access.key", access_key)
        .config("spark.hadoop.fs.s3a.secret.key", secret_key)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        # Evita algumas dores com MinIO/S3A
        .config("spark.hadoop.fs.s3a.connection.maximum", "50")
        .config("spark.hadoop.fs.s3a.attempts.maximum", "10")
        .config("spark.hadoop.fs.s3a.paging.maximum", "1000")
        .getOrCreate()
    )
    return spark


def main():
    bucket = os.environ["MINIO_BUCKET"]
    ingestion_date = os.getenv("INGESTION_DATE")  # opcional: processar um dia específico

    bronze_base = f"s3a://{bucket}/bronze/openbrewery"
    if ingestion_date:
        bronze_path = f"{bronze_base}/run_id=*/ingestion_date={ingestion_date}/*.json"
    else:
        bronze_path = f"{bronze_base}/run_id=*/ingestion_date=*/page=*.json"

    silver_path = f"s3a://{bucket}/silver/openbrewery/breweries"

    spark = build_spark()

    # Schema explícito do envelope (deixa a leitura mais estável)
    record_schema = T.StructType(
        [
            T.StructField("id", T.StringType(), True),
            T.StructField("name", T.StringType(), True),
            T.StructField("brewery_type", T.StringType(), True),
            T.StructField("address_1", T.StringType(), True),
            T.StructField("city", T.StringType(), True),
            T.StructField("state", T.StringType(), True),
            T.StructField("postal_code", T.StringType(), True),
            T.StructField("country", T.StringType(), True),
            T.StructField("longitude", T.StringType(), True),  # vem como string às vezes
            T.StructField("latitude", T.StringType(), True),
            T.StructField("phone", T.StringType(), True),
            T.StructField("website_url", T.StringType(), True),
            T.StructField("updated_at", T.StringType(), True),
        ]
    )

    envelope_schema = T.StructType(
        [
            T.StructField("source", T.StringType(), True),
            T.StructField("ingestion_date", T.StringType(), True),
            T.StructField("run_id", T.StringType(), True),
            T.StructField("page", T.LongType(), True),
            T.StructField("per_page", T.LongType(), True),
            T.StructField("records", T.ArrayType(record_schema), True),
        ]
    )

    raw = spark.read.schema(envelope_schema).json(bronze_path)

    # Explode records (lista) -> linhas
    df = (
        raw.select(
            "ingestion_date",
            "run_id",
            F.explode_outer("records").alias("r"),
        )
        .select(
            "ingestion_date",
            "run_id",
            F.col("r.id").alias("brewery_id"),
            F.col("r.name").alias("name"),
            F.col("r.brewery_type").alias("brewery_type"),
            F.col("r.address_1").alias("address_1"),
            F.col("r.city").alias("city"),
            F.col("r.state").alias("state"),
            F.col("r.postal_code").alias("postal_code"),
            F.col("r.country").alias("country"),
            F.col("r.longitude").cast("double").alias("longitude"),
            F.col("r.latitude").cast("double").alias("latitude"),
            F.col("r.phone").alias("phone"),
            F.col("r.website_url").alias("website_url"),
            F.col("r.updated_at").alias("source_updated_at"),
        )
    )

    # Remove registros sem id (defensivo)
    df = df.filter(F.col("brewery_id").isNotNull())

    # Regras simples e defensivas
    df = df.dropDuplicates(["brewery_id"])

    # Normalização (defensiva contra null)
    df = (
        df.withColumn("country", F.upper(F.trim(F.coalesce(F.col("country"), F.lit("UNKNOWN")))))
        .withColumn("state", F.trim(F.coalesce(F.col("state"), F.lit("UNKNOWN"))))
        .withColumn("city", F.trim(F.coalesce(F.col("city"), F.lit("UNKNOWN"))))
        .withColumn("brewery_type", F.lower(F.trim(F.coalesce(F.col("brewery_type"), F.lit("unknown")))))
    )

    # Particionamento por localização (o enunciado pede)
    (
        df.write.mode("overwrite")
        .partitionBy("country", "state", "city")
        .parquet(silver_path)
    )

    print(f"✅ Wrote SILVER parquet to: {silver_path}")
    spark.stop()


if __name__ == "__main__":
    main()
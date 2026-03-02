from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator

DEFAULT_ARGS = {
    "owner": "brewery",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}

SPARK_PACKAGES = "org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262"

COMMON_MINIO_ENV = {
    "MINIO_ENDPOINT": "http://minio:9000",
    "MINIO_ACCESS_KEY": "minioadmin",
    "MINIO_SECRET_KEY": "minioadmin",
    "MINIO_BUCKET": "datalake",
}

SPARK_ENV = {
    **COMMON_MINIO_ENV,
    "SPARK_SUBMIT_OPTS": "-Divy.cache.dir=/tmp/.ivy2 -Divy.home=/tmp/.ivy2",
}

with DAG(
    dag_id="brewery_medallion_manual",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2024, 1, 1),
    schedule=None,  # MANUAL
    catchup=False,
    tags=["openbrewery", "medallion"],
) as dag:

    extract = DockerOperator(
        task_id="extract_to_bronze",
        image="brewery-extractor",
        command="python /app/jobs/extract/extract_breweries.py",
        auto_remove=True,
        docker_url="unix://var/run/docker.sock",
        network_mode="brewery_default",
        environment=COMMON_MINIO_ENV,
    )

    bronze_to_silver = DockerOperator(
        task_id="bronze_to_silver",
        image="brewery-sparkjob",
        command=(
            f"/opt/spark/bin/spark-submit "
            f"--packages {SPARK_PACKAGES} "
            f"/app/jobs/transform/bronze_to_silver.py"
        ),
        auto_remove=True,
        docker_url="unix://var/run/docker.sock",
        network_mode="brewery_default",
        environment=SPARK_ENV,
    )

    check_silver = DockerOperator(
        task_id="check_silver",
        image="brewery-sparkjob",
        command=(
            f"/opt/spark/bin/spark-submit "
            f"--packages {SPARK_PACKAGES} "
            f"/app/jobs/quality/check_silver.py"
        ),
        auto_remove=True,
        docker_url="unix://var/run/docker.sock",
        network_mode="brewery_default",
        environment=SPARK_ENV,
    )

    silver_to_gold = DockerOperator(
        task_id="silver_to_gold",
        image="brewery-sparkjob",
        command=(
            f"/opt/spark/bin/spark-submit "
            f"--packages {SPARK_PACKAGES} "
            f"/app/jobs/transform/silver_to_gold.py"
        ),
        auto_remove=True,
        docker_url="unix://var/run/docker.sock",
        network_mode="brewery_default",
        environment=SPARK_ENV,
    )

    check_gold = DockerOperator(
        task_id="check_gold",
        image="brewery-sparkjob",
        command=(
            f"/opt/spark/bin/spark-submit "
            f"--packages {SPARK_PACKAGES} "
            f"/app/jobs/quality/check_gold.py"
        ),
        auto_remove=True,
        docker_url="unix://var/run/docker.sock",
        network_mode="brewery_default",
        environment=SPARK_ENV,
    )

    extract >> bronze_to_silver >> check_silver >> silver_to_gold >> check_gold
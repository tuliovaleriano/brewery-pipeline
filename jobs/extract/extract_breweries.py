import json
import os
import time
from datetime import datetime, timezone
from uuid import uuid4

import boto3
import requests
from botocore.client import Config


def api_base() -> str:
    """
    Permite trocar o endpoint via variável de ambiente (útil para testes/mocks).
    """
    return os.getenv("OPENBREWERY_API_BASE", "https://api.openbrewerydb.org/v1/breweries")


def build_bronze_key(run_id: str, ingestion_date: str, page: int) -> str:
    """
    Centraliza a regra de path do Bronze (facilita testes e evita divergência).
    """
    return (
        f"bronze/openbrewery/run_id={run_id}/ingestion_date={ingestion_date}/"
        f"page={page:05d}.json"
    )


def s3_client():
    return boto3.client(
        "s3",
        endpoint_url=os.environ["MINIO_ENDPOINT"],
        aws_access_key_id=os.environ["MINIO_ACCESS_KEY"],
        aws_secret_access_key=os.environ["MINIO_SECRET_KEY"],
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )


def fetch_page(
    page: int,
    per_page: int,
    retries: int = 5,
    backoff_sec: float = 1.5,
    timeout_sec: int = 30,
):
    params = {"per_page": per_page, "page": page}
    last_err = None

    for attempt in range(1, retries + 1):
        try:
            r = requests.get(api_base(), params=params, timeout=timeout_sec)

            # Erros transitórios clássicos: faz retry
            if r.status_code in (429, 500, 502, 503, 504):
                raise RuntimeError(f"Transient HTTP {r.status_code}: {r.text[:200]}")

            r.raise_for_status()

            data = r.json()
            if not isinstance(data, list):
                raise RuntimeError(f"Unexpected payload type: {type(data)}")
            return data

        except Exception as e:
            last_err = e
            time.sleep(backoff_sec * attempt)

    raise RuntimeError(f"Failed fetching page={page} after {retries} retries: {last_err}")


def put_json(s3, bucket: str, key: str, payload):
    body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    s3.put_object(Bucket=bucket, Key=key, Body=body, ContentType="application/json")


def main():
    bucket = os.environ["MINIO_BUCKET"]
    per_page = int(os.getenv("PER_PAGE", "200"))

    run_id = str(uuid4())
    ingestion_date = datetime.now(timezone.utc).date().isoformat()

    s3 = s3_client()

    page = 1
    total = 0

    while True:
        data = fetch_page(page=page, per_page=per_page)

        if len(data) == 0:
            break

        key = build_bronze_key(run_id=run_id, ingestion_date=ingestion_date, page=page)

        envelope = {
            "source": "openbrewerydb",
            "ingestion_date": ingestion_date,
            "run_id": run_id,
            "page": page,
            "per_page": per_page,
            "records": data,
        }

        put_json(s3, bucket=bucket, key=key, payload=envelope)

        total += len(data)
        print(f"✅ Wrote page {page} ({len(data)} records) -> s3://{bucket}/{key}")

        page += 1

    print(f"\nDONE. run_id={run_id} ingestion_date={ingestion_date} total_records={total}")


if __name__ == "__main__":
    main()
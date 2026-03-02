import json
import os
from datetime import datetime
from uuid import uuid4

import boto3
from botocore.client import Config
from dotenv import load_dotenv

def s3_client():
    endpoint = os.environ["MINIO_ENDPOINT"]
    access_key = os.environ["MINIO_ACCESS_KEY"]
    secret_key = os.environ["MINIO_SECRET_KEY"]

    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )

def main():
    load_dotenv()

    bucket = os.environ["MINIO_BUCKET"]
    run_id = str(uuid4())
    ingestion_date = datetime.utcnow().date().isoformat()

    key = f"bronze/openbrewery/run_id={run_id}/ingestion_date={ingestion_date}/hello.json"
    payload = {
        "message": "hello from smoke test",
        "run_id": run_id,
        "ingestion_date": ingestion_date,
    }

    s3 = s3_client()

    # PUT
    s3.put_object(
        Bucket=bucket,
        Key=key,
        Body=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
        ContentType="application/json",
    )
    print(f"✅ Uploaded: s3://{bucket}/{key}")

    # GET
    obj = s3.get_object(Bucket=bucket, Key=key)
    body = obj["Body"].read().decode("utf-8")
    print("✅ Downloaded content:", body)

if __name__ == "__main__":
    main()
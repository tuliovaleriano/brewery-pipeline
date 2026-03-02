from jobs.extract.extract_breweries import build_bronze_key


def test_build_bronze_key_format():
    key = build_bronze_key(run_id="RUN123", ingestion_date="2026-02-27", page=7)
    assert key == "bronze/openbrewery/run_id=RUN123/ingestion_date=2026-02-27/page=00007.json"
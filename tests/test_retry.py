import responses

from jobs.extract.extract_breweries import fetch_page


@responses.activate
def test_fetch_page_retries_on_429_then_succeeds():
    # 1ª resposta: 429
    responses.add(
        responses.GET,
        "https://api.openbrewerydb.org/v1/breweries",
        json={"error": "rate limited"},
        status=429,
    )
    # 2ª resposta: 200
    responses.add(
        responses.GET,
        "https://api.openbrewerydb.org/v1/breweries",
        json=[{"id": "ok"}],
        status=200,
    )

    data = fetch_page(page=1, per_page=200, retries=2, backoff_sec=0)
    assert data == [{"id": "ok"}]
    assert len(responses.calls) == 2
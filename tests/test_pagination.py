import responses

from jobs.extract.extract_breweries import fetch_page


@responses.activate
def test_fetch_page_returns_list():
    # Simula page=1 com 2 registros
    responses.add(
        responses.GET,
        "https://api.openbrewerydb.org/v1/breweries",
        json=[{"id": "1"}, {"id": "2"}],
        status=200,
    )

    data = fetch_page(page=1, per_page=200, retries=1, backoff_sec=0)
    assert isinstance(data, list)
    assert len(data) == 2
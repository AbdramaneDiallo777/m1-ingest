import pytest
import requests
import responses

from ingest import http, velib

URL = "https://api.example.test/station_status.json"


@pytest.fixture(autouse=True)
def pas_de_sleep(monkeypatch):
    monkeypatch.setattr(http.time, "sleep", lambda s: None)


@responses.activate
def test_fetch_renvoie_la_liste():
    responses.get(URL, json={"data": {"stations": [{"station_id": 1}]}})
    assert velib.fetch(requests.Session(), URL) == [{"station_id": 1}]


@responses.activate
def test_fetch_reponse_invalide_est_definitive():
    responses.get(URL, json={"data": {}})
    with pytest.raises(http.PermanentError):
        velib.fetch(requests.Session(), URL)
    assert len(responses.calls) == 1

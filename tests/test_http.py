import pytest
import requests
import responses

from ingest import http

URL = "https://api.example.test/items"


@pytest.fixture(autouse=True)
def pas_de_sleep(monkeypatch):
    monkeypatch.setattr(http.time, "sleep", lambda s: None)


@responses.activate
def test_429_puis_200_est_reessaye():
    responses.get(URL, status=429, headers={"Retry-After": "1"})
    responses.get(URL, json={"ok": True})
    resp = http.get_with_retry(requests.Session(), URL)
    assert resp.json() == {"ok": True}
    assert len(responses.calls) == 2


@responses.activate
def test_401_n_est_jamais_reessaye():
    responses.get(URL, status=401, body="Bad credentials")
    with pytest.raises(http.PermanentError, match="Bad credentials"):
        http.get_with_retry(requests.Session(), URL)
    assert len(responses.calls) == 1


@responses.activate
def test_abandon_apres_le_nombre_maximal_de_tentatives():
    responses.get(URL, status=503)
    with pytest.raises(requests.HTTPError):
        http.get_with_retry(requests.Session(), URL)
    assert len(responses.calls) == http.MAX_ATTEMPTS

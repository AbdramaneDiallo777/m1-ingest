import pytest
import requests
import responses

import ingest_velib as iv

URL = iv.URL
OK = {"data": {"stations": [{"station_id": 1}]}}


@pytest.fixture(autouse=True)
def pas_de_sleep(monkeypatch):
    monkeypatch.setattr(iv.time, "sleep", lambda s: None)


@responses.activate
def test_fetch_renvoie_la_liste():
    responses.get(URL, json=OK)
    assert iv.fetch() == [{"station_id": 1}]


@responses.activate
def test_429_puis_200_est_reessaye():
    responses.get(URL, status=429, headers={"Retry-After": "1"})
    responses.get(URL, json=OK)
    assert iv.fetch() == [{"station_id": 1}]
    assert len(responses.calls) == 2


@responses.activate
def test_401_n_est_jamais_reessaye():
    responses.get(URL, status=401)
    with pytest.raises(iv.PermanentError):
        iv.fetch()
    assert len(responses.calls) == 1


@responses.activate
def test_abandon_apres_le_nombre_maximal_de_tentatives():
    responses.get(URL, status=503)
    with pytest.raises(requests.HTTPError):
        iv.fetch()
    assert len(responses.calls) == iv.MAX_ATTEMPTS
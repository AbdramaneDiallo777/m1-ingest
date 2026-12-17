from datetime import datetime, timezone
from unittest.mock import MagicMock

from ingest import velib


def test_ingerer_avec_intervalle(monkeypatch):
    fetch = MagicMock(return_value=[{"station_id": 1}])
    monkeypatch.setattr(velib, "fetch", fetch)
    monkeypatch.setattr(velib, "store", MagicMock(return_value=(1, 0, 0)))
    monkeypatch.setattr(velib.db, "require_env", lambda *a: {"VELIB_URL": "http://test"})
    monkeypatch.setattr(velib.db, "connect", MagicMock())

    debut = datetime(2026, 12, 5, tzinfo=timezone.utc)
    fin = datetime(2026, 12, 6, tzinfo=timezone.utc)
    resultat = velib.ingerer(debut, fin)

    assert fetch.call_args.args[1] == "http://test"
    assert resultat == {"inserees": 1, "doublons": 0, "rejetees": 0}
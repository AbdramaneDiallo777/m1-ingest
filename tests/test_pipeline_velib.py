"""TP4 : étapes extraire / valider / charger et alerte, sans Airflow ni Oracle."""
import json
from datetime import datetime, timezone
from unittest.mock import MagicMock

import pytest

from ingest import velib
from ingest.fiabilite import ecrire_alerte
from transform import velib as transform_velib

STATIONS = [
    {"station_id": 1, "num_bikes_available": 3,
     "num_docks_available": 10, "is_renting": 1},
    {"station_id": None, "num_bikes_available": 3,
     "num_docks_available": 10, "is_renting": 1},
]
DEBUT = datetime(2026, 12, 5, tzinfo=timezone.utc)
FIN = datetime(2026, 12, 6, tzinfo=timezone.utc)


def test_extraire_ecrit_le_fichier(tmp_path, monkeypatch):
    monkeypatch.setattr(velib, "fetch", MagicMock(return_value=STATIONS))
    chemin = str(tmp_path / "velib_2026-12-05.json")
    resultat = velib.extraire(DEBUT, FIN, chemin, url="http://test")
    assert resultat == {"chemin": chemin, "lues": 2}
    assert json.load(open(chemin, encoding="utf-8")) == STATIONS


def test_valider_compte_sans_inserer(tmp_path):
    chemin = tmp_path / "stations.json"
    chemin.write_text(json.dumps(STATIONS))
    assert velib.valider(str(chemin)) == {
        "lues": 2, "valides": 1, "invalides": 1}


def test_charger_est_idempotent_cote_appel(tmp_path, monkeypatch):
    chemin = tmp_path / "stations.json"
    chemin.write_text(json.dumps(STATIONS))
    store = MagicMock(return_value=(0, 2, 0))  # relance : que des doublons
    monkeypatch.setattr(velib, "store", store)
    monkeypatch.setattr(velib.db, "connect", MagicMock())
    resultat = velib.charger(str(chemin), "airflow-20261205", url="http://test")
    assert resultat == {"inserees": 0, "doublons": 2, "rejetees": 0}
    assert store.call_args.args[5] == "airflow-20261205"


def test_panne_simulee():
    velib.verifier_panne_simulee("false")
    with pytest.raises(RuntimeError):
        velib.verifier_panne_simulee("true")


def _fausse_conn(rowcounts, fetchone=(10,)):
    conn = MagicMock()
    cur = conn.cursor.return_value.__enter__.return_value
    cur.rowcount = rowcounts
    cur.fetchone.return_value = fetchone
    return conn, cur


def test_transformer_integration_execute_le_merge():
    conn, cur = _fausse_conn(42)
    resultat = transform_velib.transformer_integration(DEBUT, FIN, conn=conn)
    assert resultat == {"lignes_integration": 42}
    assert "MERGE INTO velib_station_etat" in cur.execute.call_args.args[0]
    conn.commit.assert_called_once()


def test_construire_mart_execute_delete_puis_merge():
    conn, cur = _fausse_conn(3)
    resultat = transform_velib.construire_mart(DEBUT, FIN, conn=conn)
    assert resultat == {"lignes_mart": 6}
    assert cur.execute.call_count == 2


def test_alerte_ecrit_une_ligne(tmp_path):
    chemin = str(tmp_path / "alertes.log")
    ti = MagicMock(dag_id="pipeline_velib", task_id="extraire",
                   run_id="manual__1", try_number=4)
    ligne = ecrire_alerte(
        {"task_instance": ti, "run_id": "manual__1",
         "exception": RuntimeError("Panne simulée")}, chemin=chemin)
    assert "pipeline_velib" in ligne and "extraire" in ligne
    assert open(chemin, encoding="utf-8").read() == ligne

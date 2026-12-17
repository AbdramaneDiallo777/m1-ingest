"""Connecteur Vélib' : assemble http, store et db. Lancer : python -m ingest.velib

Pour Airflow (TP4), les étapes sont aussi exposées séparément :
extraire() écrit les stations dans un fichier, valider() les compte,
charger() les insère en staging. XCom ne transporte que le chemin et
les compteurs, jamais les données.
"""
import json
import logging
import os
import sys
import uuid

import requests

from ingest import db
from ingest.http import PermanentError, get_with_retry
from ingest.store import store
from ingest.quality import verifier_station

SOURCE = "velib"
TABLE = "velib_raw"
REJETS_TABLE = "velib_rejets"

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("ingest.velib")


def fetch(session: requests.Session, url: str) -> list[dict]:
    """Appelle l'API et renvoie la liste des stations. Ne connaît pas la base."""
    resp = get_with_retry(session, url)
    try:
        stations = resp.json()["data"]["stations"]
    except (ValueError, KeyError, TypeError) as e:
        raise PermanentError(f"réponse invalide : {e!r}") from e
    if not isinstance(stations, list) or not stations:
        raise PermanentError("liste de stations vide ou invalide")
    return stations


def ingerer(debut=None, fin=None, run_id=None) -> dict:
    """Ingère l'état actuel des stations.
    L'API n'a pas de paramètre de date : debut et fin servent seulement à la trace."""
    run_id = run_id or uuid.uuid4().hex
    log.info("run %s, intervalle [%s, %s[", run_id, debut, fin)
    url = db.require_env("VELIB_URL")["VELIB_URL"]
    stations = fetch(requests.Session(), url)
    conn = db.connect()
    try:
        inserees, doublons, rejetees = store(
            conn, TABLE, SOURCE, url, stations, run_id, "station_id",
            verifier=verifier_station, rejets_table=REJETS_TABLE)
    finally:
        conn.close()
    return {"inserees": inserees, "doublons": doublons, "rejetees": rejetees}


def extraire(debut, fin, chemin: str, url: str | None = None) -> dict:
    """Extrait l'état actuel des stations et l'écrit en JSON dans `chemin`.

    L'API Vélib' n'accepte pas de paramètre de date : debut/fin sont
    l'intervalle logique du run, journalisés pour la trace. Cette source
    n'est donc pas rejouable pour un jour passé ; un backfill ne peut
    retraiter que ce qui est déjà en staging (voir README TP4).
    Renvoie {"chemin": ..., "lues": n} pour XCom.
    """
    url = url or db.require_env("VELIB_URL")["VELIB_URL"]
    log.info("extraction, intervalle [%s, %s[", debut, fin)
    stations = fetch(requests.Session(), url)
    dossier = os.path.dirname(os.path.abspath(chemin))
    os.makedirs(dossier, exist_ok=True)
    with open(chemin, "w", encoding="utf-8") as f:
        json.dump(stations, f)
    log.info("%d stations écrites dans %s", len(stations), chemin)
    return {"chemin": chemin, "lues": len(stations)}


def valider(chemin: str) -> dict:
    """Compte les stations valides et invalides du fichier, sans rien insérer.

    Le rejet effectif (avec raison) reste fait par store() au chargement.
    """
    with open(chemin, encoding="utf-8") as f:
        stations = json.load(f)
    invalides = sum(1 for s in stations if verifier_station(s))
    resultat = {"lues": len(stations), "valides": len(stations) - invalides,
                "invalides": invalides}
    log.info("validation : %s", resultat)
    return resultat


def charger(chemin: str, run_id: str, url: str | None = None) -> dict:
    """Charge le fichier extrait en staging. Idempotent : relancer le même
    fichier donne 0 insérée, que des doublons (contrainte d'unicité)."""
    url = url or db.require_env("VELIB_URL")["VELIB_URL"]
    with open(chemin, encoding="utf-8") as f:
        stations = json.load(f)
    conn = db.connect()
    try:
        inserees, doublons, rejetees = store(
            conn, TABLE, SOURCE, url, stations, run_id, "station_id",
            verifier=verifier_station, rejets_table=REJETS_TABLE)
    finally:
        conn.close()
    resultat = {"inserees": inserees, "doublons": doublons, "rejetees": rejetees}
    log.info("chargement run %s : %s", run_id, resultat)
    return resultat


def verifier_panne_simulee(simulate_failure) -> None:
    """Lève si la Variable simulate_failure vaut true (démo de panne TP4)."""
    if simulate_failure is True or str(simulate_failure).lower() == "true":
        raise RuntimeError("Panne simulée (Variable simulate_failure = true)")


def main() -> int:
    try:
        r = ingerer()
    except Exception:
        log.exception("échec de l'ingestion")
        return 1
    print(f"{r['inserees']} insérées, {r['doublons']} doublons, {r['rejetees']} rejetées")
    return 0


if __name__ == "__main__":
    sys.exit(main())
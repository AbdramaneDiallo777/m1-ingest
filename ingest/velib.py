"""Connecteur Vélib' : assemble http, store et db. Lancer : python -m ingest.velib"""
import logging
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


def main() -> int:
    run_id = uuid.uuid4().hex
    log.info("run %s démarré", run_id)
    try:
        url = db.require_env("VELIB_URL")["VELIB_URL"]
        stations = fetch(requests.Session(), url)
        conn = db.connect()
        try:
                        inserees, doublons, rejetees = store(
                conn, TABLE, SOURCE, url, stations, run_id, "station_id",
                verifier=verifier_station, rejets_table=REJETS_TABLE)
        finally:
            conn.close()
    except Exception:
        log.exception("run %s : échec, rien n'a été écrit", run_id)
        return 1
    print(f"run {run_id} : {inserees} insérées, {doublons} doublons, {rejetees} rejetées")
    return 0


if __name__ == "__main__":
    sys.exit(main())

import hashlib
import json
import logging
import os
import random
import sys
import time
import uuid

import oracledb
import requests
from dotenv import load_dotenv

load_dotenv()

SOURCE = "velib"
URL = "https://velib-metropole-opendata.smovengo.cloud/opendata/Velib_Metropole/station_status.json"
TIMEOUT = 10
RETRYABLE = {429, 500, 502, 503, 504}
MAX_ATTEMPTS = 5
BASE = 1.0
CAP = 60.0

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("ingest_velib")


class PermanentError(Exception):
    """Erreur qu'il est inutile de réessayer (4xx, réponse invalide)."""


def backoff(attempt: int, base: float = BASE, cap: float = CAP) -> float:
    """1 s, 2 s, 4 s... plafonné, plus un petit jitter aléatoire."""
    return min(cap, base * 2 ** (attempt - 1)) + random.uniform(0, 0.5)


def retry_delay(resp: requests.Response, attempt: int) -> float:
    """Écoute Retry-After s'il est présent, sinon backoff exponentiel."""
    retry_after = resp.headers.get("Retry-After")
    if retry_after:
        try:
            return min(CAP, float(retry_after))
        except ValueError:
            pass
    return backoff(attempt)


def get_with_retry(session: requests.Session, url: str, max_attempts: int = MAX_ATTEMPTS):
    for attempt in range(1, max_attempts + 1):
        try:
            resp = session.get(url, timeout=TIMEOUT)
        except (requests.ConnectionError, requests.Timeout) as e:
            if attempt == max_attempts:
                raise
            delay = backoff(attempt)
            log.warning("réseau (%s), tentative %d/%d, attente %.1f s", type(e).__name__, attempt, max_attempts, delay)
            time.sleep(delay)
            continue
        if resp.status_code < 400:
            return resp
        if resp.status_code in RETRYABLE:
            if attempt == max_attempts:
                resp.raise_for_status()
            delay = retry_delay(resp, attempt)
            log.warning("HTTP %d, tentative %d/%d, attente %.1f s", resp.status_code, attempt, max_attempts, delay)
            time.sleep(delay)
            continue
        raise PermanentError(f"HTTP {resp.status_code} sur {url}")  # 4xx : inutile d'insister


def fetch(session: requests.Session | None = None) -> list[dict]:
    """Appelle l'API et renvoie la liste des stations. Ne connaît pas la base."""
    session = session or requests.Session()
    resp = get_with_retry(session, URL)
    try:
        stations = resp.json()["data"]["stations"]
    except (ValueError, KeyError, TypeError) as e:
        raise PermanentError(f"réponse invalide : {e!r}") from e
    if not isinstance(stations, list) or not stations:
        raise PermanentError("liste de stations vide ou invalide")
    return stations


def db_config() -> dict:
    manquantes = [v for v in ("DB_USER", "DB_PASSWORD", "DB_DSN") if not os.environ.get(v)]
    if manquantes:
        raise RuntimeError(f"Variables manquantes dans .env : {', '.join(manquantes)}")
    return dict(
        user=os.environ["DB_USER"],
        password=os.environ["DB_PASSWORD"],
        dsn=os.environ["DB_DSN"],
    )


def store(items: list[dict], run_id: str) -> tuple[int, int]:
    """Insère une ligne par station. Tout est écrit, ou rien. Ne connaît pas l'API."""
    inserees = doublons = rejetees = 0
    with oracledb.connect(**db_config()) as conn:
        with conn.cursor() as cur:
            try:
                for item in items:
                    if not isinstance(item, dict) or item.get("station_id") is None:
                        rejetees += 1
                        log.warning("station rejetée (pas de station_id) : %.100s", item)
                        continue
                    external_id = str(item["station_id"])
                    raw = json.dumps(item, sort_keys=True)
                    payload_hash = hashlib.sha256(raw.encode("utf-8")).hexdigest()
                    try:
                        cur.execute(
                            "INSERT INTO velib_raw "
                            "(source, endpoint, external_id, run_id, payload, payload_hash) "
                            "VALUES (:1, :2, :3, :4, :5, :6)",
                            [SOURCE, URL, external_id, run_id, raw, payload_hash],
                        )
                        inserees += 1
                    except oracledb.IntegrityError as e:
                        if "ORA-00001" in str(e):
                            doublons += 1
                        else:
                            raise
                conn.commit()
            except Exception:
                conn.rollback()
                raise
    log.info("run %s : lues=%d insérées=%d doublons=%d rejetées=%d",
             run_id, len(items), inserees, doublons, rejetees)
    return inserees, doublons


def main() -> int:
    run_id = uuid.uuid4().hex
    log.info("run %s démarré", run_id)
    try:
        inserees, doublons = store(fetch(), run_id)
    except Exception:
        log.exception("run %s : échec, rien n'a été écrit", run_id)
        return 1
    print(f"run {run_id} : {inserees} insérées, {doublons} doublons")
    return 0


if __name__ == "__main__":
    sys.exit(main())
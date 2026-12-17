"""Connexion Oracle. La configuration vient de l'environnement, rien n'est en dur.

Variables attendues (dans .env en local, dans le compose sous Airflow) :
- DB_USER / DB_PASSWORD / DB_DSN : connexion staging (défaut)
- INTEGRATION_DB_USER / INTEGRATION_DB_PASSWORD : connexion integration
- MART_DB_USER / MART_DB_PASSWORD : connexion mart
Le DSN est commun (DB_DSN). Aucun mot de passe dans le code ni dans Git.
"""
import os

import oracledb
from dotenv import load_dotenv

load_dotenv()


def require_env(*names: str) -> dict:
    """Renvoie les variables demandées, ou échoue en nommant celles qui manquent."""
    manquantes = [n for n in names if not os.environ.get(n)]
    if manquantes:
        raise RuntimeError(f"Variables manquantes dans l'environnement : {', '.join(manquantes)}")
    return {n: os.environ[n] for n in names}


def connect(prefix: str = "") -> oracledb.Connection:
    """Ouvre une connexion Oracle.

    Sans préfixe : DB_USER / DB_PASSWORD (staging).
    Avec préfixe "INTEGRATION" ou "MART" : <PREFIXE>_DB_USER / <PREFIXE>_DB_PASSWORD.
    """
    if prefix:
        cfg = require_env(f"{prefix}_DB_USER", f"{prefix}_DB_PASSWORD", "DB_DSN")
        user, password = cfg[f"{prefix}_DB_USER"], cfg[f"{prefix}_DB_PASSWORD"]
    else:
        cfg = require_env("DB_USER", "DB_PASSWORD", "DB_DSN")
        user, password = cfg["DB_USER"], cfg["DB_PASSWORD"]
    return oracledb.connect(user=user, password=password, dsn=cfg["DB_DSN"])


def ping() -> bool:
    """True si Oracle répond. Utilisé par le sensor du DAG."""
    conn = connect()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT 1 FROM DUAL")
            return cur.fetchone() is not None
    finally:
        conn.close()

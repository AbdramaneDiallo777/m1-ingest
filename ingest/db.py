"""Connexion Oracle. La configuration vient de .env, rien n'est en dur."""
import os

import oracledb
from dotenv import load_dotenv

load_dotenv()


def require_env(*names: str) -> dict:
    """Renvoie les variables demandées, ou échoue en nommant celles qui manquent."""
    manquantes = [n for n in names if not os.environ.get(n)]
    if manquantes:
        raise RuntimeError(f"Variables manquantes dans .env : {', '.join(manquantes)}")
    return {n: os.environ[n] for n in names}


def connect() -> oracledb.Connection:
    cfg = require_env("DB_USER", "DB_PASSWORD", "DB_DSN")
    return oracledb.connect(user=cfg["DB_USER"], password=cfg["DB_PASSWORD"], dsn=cfg["DB_DSN"])

# Les fonctions get_checkpoint / set_checkpoint seront ajoutées ici
# quand la table checkpoints (migrations de la séance 2) sera en place.

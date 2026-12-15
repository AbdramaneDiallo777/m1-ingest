"""Insertion en staging : une ligne par objet, doublons attrapés. Ne connaît pas l'API."""
import hashlib
import json
import logging

import oracledb

log = logging.getLogger(__name__)


def _hash(raw: str) -> str:
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def _raisons(item, id_field: str, verifier) -> list[str]:
    """Liste des règles non respectées par l'objet (vide si l'objet est valide)."""
    if not isinstance(item, dict):
        return ["objet non valide"]
    raisons = verifier(item) if verifier is not None else []
    if not raisons and item.get(id_field) is None:
        raisons = [f"{id_field} manquant"]
    return raisons


def store(conn, table: str, source: str, endpoint: str, items: list[dict],
          run_id: str, id_field: str, verifier=None,
          rejets_table: str | None = None) -> tuple[int, int, int]:
    """Insère les objets valides, met les autres dans la table de rejets, commit une fois.
    Renvoie (insérées, doublons, rejetées)."""
    for nom in (table, rejets_table):
        if nom is not None and not nom.isidentifier():
            raise ValueError(f"nom de table invalide : {nom!r}")
    sql = (f"INSERT INTO {table} "
           "(source, endpoint, external_id, run_id, payload, payload_hash) "
           "VALUES (:1, :2, :3, :4, :5, :6)")
    sql_rejet = None
    if rejets_table:
        sql_rejet = (f"INSERT INTO {rejets_table} "
                     "(source, external_id, run_id, reason, payload, payload_hash) "
                     "VALUES (:1, :2, :3, :4, :5, :6)")
    inserees = doublons = rejetees = 0
    cur = conn.cursor()
    try:
        for item in items:
            raisons = _raisons(item, id_field, verifier)
            if raisons:
                rejetees += 1
                log.warning("objet rejeté (%s) : %.100s", "; ".join(raisons), item)
                if sql_rejet:
                    raw = json.dumps(item, sort_keys=True)
                    external_id = None
                    if isinstance(item, dict) and item.get(id_field) not in (None, ""):
                        external_id = str(item[id_field])
                    try:
                        cur.execute(sql_rejet, [source, external_id, run_id,
                                                "; ".join(raisons), raw, _hash(raw)])
                    except oracledb.IntegrityError as e:
                        if "ORA-00001" not in str(e):  # déjà rejeté lors d'un run précédent
                            raise
                continue
            raw = json.dumps(item, sort_keys=True)
            try:
                cur.execute(sql, [source, endpoint, str(item[id_field]), run_id, raw, _hash(raw)])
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
    finally:
        cur.close()
    log.info("run %s : lues=%d insérées=%d doublons=%d rejetées=%d",
             run_id, len(items), inserees, doublons, rejetees)
    return inserees, doublons, rejetees
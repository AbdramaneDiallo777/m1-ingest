"""Insertion en staging : une ligne par objet, doublons attrapés. Ne connaît pas l'API."""
import hashlib
import json
import logging

import oracledb

log = logging.getLogger(__name__)


def store(conn, table: str, source: str, endpoint: str, items: list[dict],
          run_id: str, id_field: str) -> tuple[int, int, int]:
    """Insère les objets, commit une fois. Renvoie (insérées, doublons, rejetées)."""
    if not table.isidentifier():
        raise ValueError(f"nom de table invalide : {table!r}")
    sql = (f"INSERT INTO {table} "
           "(source, endpoint, external_id, run_id, payload, payload_hash) "
           "VALUES (:1, :2, :3, :4, :5, :6)")
    inserees = doublons = rejetees = 0
    cur = conn.cursor()
    try:
        for item in items:
            if not isinstance(item, dict) or item.get(id_field) is None:
                rejetees += 1
                log.warning("objet rejeté (pas de %s) : %.100s", id_field, item)
                continue
            raw = json.dumps(item, sort_keys=True)
            payload_hash = hashlib.sha256(raw.encode("utf-8")).hexdigest()
            try:
                cur.execute(sql, [source, endpoint, str(item[id_field]), run_id, raw, payload_hash])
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

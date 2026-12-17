"""Transformations Vélib' : staging -> integration -> mart (TP3, orchestrées au TP4).

Le SQL est celui de m1-sql (010_transform_integration.sql et
030_transform_mart.sql), recopié ici parce que le conteneur Airflow ne
monte que m1-ingestion. Chaque fonction se connecte avec l'utilisateur
de son schéma (INTEGRATION_* / MART_*, voir ingest/db.py).

Les transformations retraitent tout le staging / toute l'intégration,
sans filtrer sur l'intervalle : elles sont idempotentes (MERGE sur clé
métier), donc un backfill ou un Clear ne crée aucun doublon. L'intervalle
logique est journalisé pour la trace, jamais remplacé par l'heure courante.
"""
import logging

from ingest import db

log = logging.getLogger(__name__)

SQL_INTEGRATION = "-- A lancer depuis la connexion oracle-free-integration.\n-- Garde la derniere version de chaque releve (station_id + last_reported) et l'ecrit dans integration.\nMERGE INTO velib_station_etat t\nUSING (\n  SELECT station_id, last_reported_at, station_code, num_bikes_available,\n         num_docks_available, is_installed, is_renting, is_returning, ingested_at, run_id\n  FROM (\n    SELECT TO_NUMBER(r.external_id) AS station_id,\n           TIMESTAMP '1970-01-01 00:00:00'\n             + NUMTODSINTERVAL(JSON_VALUE(r.payload, '$.last_reported' RETURNING NUMBER), 'SECOND')\n             AS last_reported_at,\n           JSON_VALUE(r.payload, '$.stationCode') AS station_code,\n           JSON_VALUE(r.payload, '$.num_bikes_available' RETURNING NUMBER) AS num_bikes_available,\n           JSON_VALUE(r.payload, '$.num_docks_available' RETURNING NUMBER) AS num_docks_available,\n           JSON_VALUE(r.payload, '$.is_installed' RETURNING NUMBER) AS is_installed,\n           JSON_VALUE(r.payload, '$.is_renting' RETURNING NUMBER) AS is_renting,\n           JSON_VALUE(r.payload, '$.is_returning' RETURNING NUMBER) AS is_returning,\n           r.ingested_at,\n           r.run_id,\n           ROW_NUMBER() OVER (\n             PARTITION BY r.external_id, JSON_VALUE(r.payload, '$.last_reported')\n             ORDER BY r.ingested_at DESC, r.id DESC\n           ) AS rang\n    FROM staging.velib_raw r\n  )\n  WHERE rang = 1\n) s\nON (t.station_id = s.station_id AND t.last_reported_at = s.last_reported_at)\nWHEN MATCHED THEN UPDATE SET\n  t.station_code        = s.station_code,\n  t.num_bikes_available = s.num_bikes_available,\n  t.num_docks_available = s.num_docks_available,\n  t.is_installed        = s.is_installed,\n  t.is_renting          = s.is_renting,\n  t.is_returning        = s.is_returning,\n  t.ingested_at         = s.ingested_at,\n  t.run_id              = s.run_id\n  WHERE DECODE(t.station_code, s.station_code, 0, 1) = 1\n     OR DECODE(t.num_bikes_available, s.num_bikes_available, 0, 1) = 1\n     OR DECODE(t.num_docks_available, s.num_docks_available, 0, 1) = 1\n     OR DECODE(t.is_installed, s.is_installed, 0, 1) = 1\n     OR DECODE(t.is_renting, s.is_renting, 0, 1) = 1\n     OR DECODE(t.is_returning, s.is_returning, 0, 1) = 1\nWHEN NOT MATCHED THEN INSERT\n  (station_id, last_reported_at, station_code, num_bikes_available, num_docks_available,\n   is_installed, is_renting, is_returning, ingested_at, run_id)\nVALUES\n  (s.station_id, s.last_reported_at, s.station_code, s.num_bikes_available, s.num_docks_available,\n   s.is_installed, s.is_renting, s.is_returning, s.ingested_at, s.run_id);"

SQL_MART = ['-- A lancer depuis la connexion oracle-free-mart.\n-- Question : combien de velos disponibles en moyenne par jour, sur les stations en service ?\n-- Une station en service = is_renting = 1.\n\n-- 1. Retire les jours qui ne font plus partie du resultat.\nDELETE FROM velib_dispo_jour\nWHERE jour NOT IN (\n  SELECT TRUNC(last_reported_at)\n  FROM integration.velib_station_etat\n  WHERE is_renting = 1\n);\n\n-- 2. Ajoute ou met a jour les jours calcules.', 'MERGE INTO velib_dispo_jour t\nUSING (\n  SELECT TRUNC(last_reported_at)              AS jour,\n         ROUND(AVG(num_bikes_available), 2)   AS velos_moyens,\n         ROUND(AVG(num_docks_available), 2)   AS bornes_moyennes,\n         COUNT(*)                             AS nb_lignes\n  FROM integration.velib_station_etat\n  WHERE is_renting = 1\n  GROUP BY TRUNC(last_reported_at)\n) s\nON (t.jour = s.jour)\nWHEN MATCHED THEN UPDATE SET\n  t.velos_moyens    = s.velos_moyens,\n  t.bornes_moyennes = s.bornes_moyennes,\n  t.nb_lignes       = s.nb_lignes\n  WHERE t.velos_moyens    <> s.velos_moyens\n     OR t.bornes_moyennes <> s.bornes_moyennes\n     OR t.nb_lignes       <> s.nb_lignes\nWHEN NOT MATCHED THEN INSERT (jour, velos_moyens, bornes_moyennes, nb_lignes)\nVALUES (s.jour, s.velos_moyens, s.bornes_moyennes, s.nb_lignes)']


def _executer(conn, statements) -> int:
    """Exécute les instructions, commit une fois, renvoie le total de lignes touchées."""
    total = 0
    with conn.cursor() as cur:
        for sql in statements:
            cur.execute(sql)
            total += max(cur.rowcount, 0)
    conn.commit()
    return total


def transformer_integration(debut=None, fin=None, conn=None) -> dict:
    """staging.velib_raw -> integration.velib_station_etat (MERGE idempotent)."""
    log.info("transformation integration, intervalle [%s, %s[", debut, fin)
    propre = conn is None
    conn = conn or db.connect("INTEGRATION")
    try:
        lignes = _executer(conn, [SQL_INTEGRATION])
    finally:
        if propre:
            conn.close()
    log.info("integration : %d lignes fusionnées", lignes)
    return {"lignes_integration": lignes}


def construire_mart(debut=None, fin=None, conn=None) -> dict:
    """integration.velib_station_etat -> mart.velib_dispo_jour (DELETE + MERGE)."""
    log.info("construction mart, intervalle [%s, %s[", debut, fin)
    propre = conn is None
    conn = conn or db.connect("MART")
    try:
        lignes = _executer(conn, SQL_MART)
    finally:
        if propre:
            conn.close()
    log.info("mart : %d lignes touchées", lignes)
    return {"lignes_mart": lignes}


def rapport(debut=None, fin=None, compteurs=None, conn=None) -> dict:
    """Compteurs finaux du run, journalisés (c'est la sortie de la démo TP4)."""
    propre = conn is None
    conn = conn or db.connect("MART")
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT count(*) FROM integration.velib_station_etat")
            nb_integration = cur.fetchone()[0]
            cur.execute("SELECT count(*) FROM velib_dispo_jour")
            nb_jours_mart = cur.fetchone()[0]
    finally:
        if propre:
            conn.close()
    resultat = {"intervalle": [str(debut), str(fin)], "compteurs": compteurs or {},
                "lignes_integration_total": nb_integration,
                "jours_mart_total": nb_jours_mart}
    log.info("rapport run, intervalle [%s, %s[ : %s", debut, fin, resultat)
    return resultat

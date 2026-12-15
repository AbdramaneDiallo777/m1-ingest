"""Démonstration : 4 fausses stations, une par règle de qualité cassée."""
import uuid

from ingest import db
from ingest.quality import verifier_station
from ingest.store import store

FAUSSES = [
    {"station_id": None, "num_bikes_available": 3, "num_docks_available": 10, "is_renting": 1},
    {"station_id": 900000002, "num_bikes_available": -4, "num_docks_available": 10, "is_renting": 1},
    {"station_id": 900000003, "num_bikes_available": 3, "num_docks_available": "beaucoup", "is_renting": 1},
    {"station_id": 900000004, "num_bikes_available": 3, "num_docks_available": 10, "is_renting": 5},
]

run_id = "demo-" + uuid.uuid4().hex[:8]
conn = db.connect()
try:
    resultat = store(conn, "velib_raw", "velib", "demo", FAUSSES, run_id, "station_id",
                     verifier=verifier_station, rejets_table="velib_rejets")
finally:
    conn.close()
print(f"run {run_id} : (insérées, doublons, rejetées) = {resultat}")
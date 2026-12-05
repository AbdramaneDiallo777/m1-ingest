import hashlib
import json
import os
import uuid

import oracledb
import requests
from dotenv import load_dotenv

load_dotenv()

SOURCE = "velib"
URL = "https://velib-metropole-opendata.smovengo.cloud/opendata/Velib_Metropole/station_status.json"

def fetch() -> list[dict]:
    reponse = requests.get(URL, timeout=10)
    reponse.raise_for_status()
    return reponse.json()["data"]["stations"]


def store(items: list[dict], run_id: str) -> tuple[int, int]:
    inserees = 0
    doublons = 0
    conn = oracledb.connect(
        user=os.environ["DB_USER"],
        password=os.environ["DB_PASSWORD"],
        dsn=os.environ["DB_DSN"],
    )
    cur = conn.cursor()
    for item in items:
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
    cur.close()
    conn.close()
    return inserees, doublons


if __name__ == "__main__":
    run_id = uuid.uuid4().hex
    inserees, doublons = store(fetch(), run_id)
    print(f"run {run_id} : {inserees} insérées, {doublons} doublons")
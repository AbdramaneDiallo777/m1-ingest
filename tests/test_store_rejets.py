import oracledb

from ingest.quality import verifier_station
from ingest.store import store


class FauxCurseur:
    def __init__(self):
        self.appels = []
        self.vus = set()

    def execute(self, sql, params):
        self.appels.append((sql.split()[2], params))
        cle = (sql.split()[2], params[-1])
        if cle in self.vus:
            raise oracledb.IntegrityError("ORA-00001: contrainte unique violée")
        self.vus.add(cle)

    def close(self):
        pass


class FausseConnexion:
    def __init__(self):
        self.curseur = FauxCurseur()
        self.commits = 0
        self.rollbacks = 0

    def cursor(self):
        return self.curseur

    def commit(self):
        self.commits += 1

    def rollback(self):
        self.rollbacks += 1


BONNE = {"station_id": 1, "num_bikes_available": 5, "num_docks_available": 10, "is_renting": 1}
MAUVAISE = {"station_id": 2, "num_bikes_available": -4, "num_docks_available": 10, "is_renting": 1}
SANS_ID = {"num_bikes_available": 5, "num_docks_available": 10, "is_renting": 1}


def lancer(conn, items):
    return store(conn, "velib_raw", "velib", "http://x", items, "run1", "station_id",
                 verifier=verifier_station, rejets_table="velib_rejets")


def test_les_mauvaises_stations_vont_dans_la_table_de_rejets():
    conn = FausseConnexion()
    assert lancer(conn, [BONNE, MAUVAISE, SANS_ID]) == (1, 0, 2)
    tables = [t for t, _ in conn.curseur.appels]
    assert tables.count("velib_raw") == 1
    assert tables.count("velib_rejets") == 2
    assert conn.commits == 1


def test_relance_ne_compte_pas_deux_fois_les_doublons():
    conn = FausseConnexion()
    lancer(conn, [BONNE, MAUVAISE])
    assert lancer(conn, [BONNE, MAUVAISE]) == (0, 1, 1)


def test_sans_verifier_comportement_d_origine():
    conn = FausseConnexion()
    assert store(conn, "velib_raw", "velib", "http://x", [BONNE, SANS_ID], "r", "station_id") == (1, 0, 1)
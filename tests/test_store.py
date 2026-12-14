import oracledb

from ingest.store import store


class FakeCursor:
    def __init__(self):
        self.seen = set()
        self.inserts = 0

    def execute(self, sql, params):
        cle = (params[0], params[2], params[5])  # source, external_id, hash
        if cle in self.seen:
            raise oracledb.IntegrityError("ORA-00001: unique constraint violated")
        self.seen.add(cle)
        self.inserts += 1

    def close(self):
        pass


class FakeConn:
    def __init__(self):
        self.cur = FakeCursor()
        self.commits = 0
        self.rollbacks = 0

    def cursor(self):
        return self.cur

    def commit(self):
        self.commits += 1

    def rollback(self):
        self.rollbacks += 1


def test_comptage_des_doublons_et_un_seul_commit():
    conn = FakeConn()
    items = [{"id": 1}, {"id": 1}, {"id": 2}, {"sans_id": 3}]
    assert store(conn, "t_raw", "src", "url", items, "run1", "id") == (2, 1, 1)
    assert conn.commits == 1
    assert conn.rollbacks == 0

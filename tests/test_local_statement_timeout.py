"""with-conn-timeout：長任務每段 DB 工作都在自己的 transaction 內先下 SET LOCAL statement_timeout。

走 transaction pooler 時連線啟動參數的 timeout 會被丟掉、session 級 SET 會殘留給別人，
所以 timeout 必須是 transaction-local，而且每段工作結束就 commit／rollback。
"""
from datetime import date

import pytest

import config
from storage.db import local_statement_timeout


class FakeCursor:
    def __init__(self, conn):
        self.conn = conn
        self.rowcount = 0

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, sql, params=None):
        if self.conn.autocommit and "set_config" in sql:
            raise AssertionError("set_config(..., true) 在 autocommit 下不會留到下一句")
        self.conn.log.append(("execute", sql.strip().split()[0:3], params, self.conn.autocommit))
        if self.conn.fail_on and self.conn.fail_on in sql:
            raise RuntimeError("canceling statement due to statement timeout")

    def fetchone(self):
        return (0,)

    def fetchall(self):
        return []


class FakeConn:
    def __init__(self, autocommit=True, fail_on=None):
        self.autocommit = autocommit
        self.fail_on = fail_on
        self.log = []

    def cursor(self):
        return FakeCursor(self)

    def commit(self):
        self.log.append(("commit",))

    def rollback(self):
        self.log.append(("rollback",))

    def close(self):
        self.log.append(("close",))


def _set_config_calls(conn):
    return [e for e in conn.log if e[0] == "execute" and "set_config" in " ".join(e[1])]


def test_sets_local_timeout_first_and_restores_autocommit():
    conn = FakeConn(autocommit=True)
    with local_statement_timeout(conn, 300_000) as c:
        assert c.autocommit is False
        with c.cursor() as cur:
            cur.execute("SELECT 1")
    assert conn.autocommit is True
    first = conn.log[0]
    assert "set_config" in " ".join(first[1]) and first[2] == ("300000",)
    assert conn.log[-1] == ("commit",)


def test_rollback_and_restore_on_timeout_error():
    conn = FakeConn(autocommit=True, fail_on="UPDATE")
    with pytest.raises(RuntimeError, match="statement timeout"):
        with local_statement_timeout(conn, 1000):
            with conn.cursor() as cur:
                cur.execute("UPDATE t SET x = 1")
    assert conn.log[-1] == ("rollback",)
    assert conn.autocommit is True


def test_non_autocommit_connection_stays_non_autocommit():
    conn = FakeConn(autocommit=False)
    with local_statement_timeout(conn, 5000):
        pass
    assert conn.autocommit is False
    assert conn.log[-1] == ("commit",)


def test_satellite_passes_bounds_every_db_step(monkeypatch):
    import collectors.satellite_passes_daily as sp

    conn = FakeConn(autocommit=True)
    monkeypatch.setattr(config, "SUPABASE_DB_URL", "postgres://example", raising=False)
    monkeypatch.setattr(sp, "connect_supabase", lambda **kw: conn)
    seen = []

    def step(name, ret):
        def fn(c, *a, **k):
            assert c.autocommit is False, f"{name} 不在 bounded transaction 內"
            assert _set_config_calls(c), f"{name} 前沒有 SET LOCAL"
            seen.append(name)
            return ret
        return fn

    monkeypatch.setattr(sp, "fetch_cn_tles_for_day", step("fetch", []))
    monkeypatch.setattr(sp, "update_counties_for_range", step("counties", 0))
    monkeypatch.setattr(sp, "rebuild_daily", step("daily", 0))
    collector = sp.SatellitePassesDailyCollector.__new__(sp.SatellitePassesDailyCollector)
    collector.name = "satellite_passes_daily"
    monkeypatch.setattr(collector, "_refresh_isr_daily", step("isr", 0))
    monkeypatch.setattr(collector, "_report_direct_write_heartbeat", lambda c, n: None)

    collector.collect()
    assert seen == ["fetch", "fetch", "counties", "daily", "isr"]
    # fetch×2、counties、daily、isr 各一次 SET LOCAL；每段結束就 commit，autocommit 最後還原
    assert len(_set_config_calls(conn)) == 5
    assert all(e[2] == (str(sp.SatellitePassesDailyCollector.STATEMENT_TIMEOUT_MS),) for e in _set_config_calls(conn))
    assert conn.autocommit is True and conn.log[-1] == ("close",)


def test_waste_match_find_commits_before_osrm_and_bounds_writes(monkeypatch):
    import collectors.waste_match as wm

    conn = FakeConn(autocommit=False)
    collector = wm.WasteMatchCollector.__new__(wm.WasteMatchCollector)
    collector.cities = ["tainan"]
    monkeypatch.setattr(config, "WASTE_MATCH_MAX_TRIPS", 10, raising=False)

    trips = collector._find_unmatched_trips(conn, date(2026, 12, 16))
    assert trips == []
    # 查詢前先 SET LOCAL，查完立刻 commit（呼叫 OSRM 時不留 idle transaction）
    assert "set_config" in " ".join(conn.log[0][1])
    assert conn.log[-1] == ("commit",)
    assert conn.log[0][2] == (str(wm.STATEMENT_TIMEOUT_MS),)

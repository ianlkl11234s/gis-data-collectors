"""溫度網格：同一觀測時間只寫一次（pulse-board #416）。

氣象署還沒更新時會抓到同一個觀測時間；live.temperature_grids 沒有唯一限制，
重寫會讓每格變兩筆，前端照順序對位就整張圖錯位。
"""
from contextlib import contextmanager
from datetime import datetime
from unittest.mock import MagicMock

import pytest

import collectors  # noqa: F401  先載入，避開 storage 與 collectors 的循環 import
from storage.supabase_tables import TABLE_MAP
from storage.supabase_writer import SupabaseWriter

T15 = '2027-01-02T15:00:00+08:00'
T16 = '2027-01-02T16:00:00+08:00'


class FakeDb:
    """只記得表裡有哪些觀測時間；兩個 writer 共用同一份＝程式重啟後 DB 還在。"""

    def __init__(self):
        self.rows = []
        self.sql = []

    def cursor(self):
        db = self

        class Cur:
            result = []

            def execute(self, sql, params=None):
                db.sql.append(sql)
                if 'unnest' in sql:
                    have = {datetime.fromisoformat(str(r[3])) for r in db.rows}
                    self.result = [(raw,) for raw in params[0] if datetime.fromisoformat(raw) in have]

            def fetchall(self):
                return self.result

        return Cur()


def _writer(db, monkeypatch):
    w = SupabaseWriter.__new__(SupabaseWriter)
    w._pool = MagicMock()

    @contextmanager
    def txn(_conn):
        yield db.cursor()

    monkeypatch.setattr(w, '_txn', txn, raising=False)
    monkeypatch.setattr('storage.supabase_writer.execute_values',
                        lambda cur, sql, values, page_size=100, **kw: db.rows.extend(values))
    return w


def _records(w, observed, temps=((20.1, None), (19.5, -3.2))):
    result = {'observation_time': observed, 'data': [list(r) for r in temps],
              'geo_info': {'bottom_left_lat': 21.88, 'bottom_left_lon': 120.0, 'resolution_deg': 0.03}}
    return w._transform_temperature(result, datetime.fromisoformat(observed))


def test_same_observed_time_is_not_written_twice(monkeypatch):
    db = FakeDb()
    w = _writer(db, monkeypatch)
    assert w._write_to_db(None, 'temperature', _records(w, T15), None) == (3, 'dedup')
    assert w._write_to_db(None, 'temperature', _records(w, T15), None) == (0, 'dedup')
    assert len(db.rows) == 3


def test_new_observed_time_is_written(monkeypatch):
    db = FakeDb()
    w = _writer(db, monkeypatch)
    w._write_to_db(None, 'temperature', _records(w, T15), None)
    assert w._write_to_db(None, 'temperature', _records(w, T16), None) == (3, 'dedup')
    assert len(db.rows) == 6


def test_still_skipped_after_restart_and_with_other_timezone(monkeypatch):
    db = FakeDb()
    w = _writer(db, monkeypatch)
    w._write_to_db(None, 'temperature', _records(w, T15), None)
    restarted = _writer(db, monkeypatch)
    same_moment_utc = '2027-01-02T07:00:00+00:00'
    assert restarted._write_to_db(None, 'temperature', _records(restarted, same_moment_utc), None) == (0, 'dedup')
    assert len(db.rows) == 3


def test_lock_is_taken_before_checking(monkeypatch):
    db = FakeDb()
    w = _writer(db, monkeypatch)
    w._write_to_db(None, 'temperature', _records(w, T15), None)
    assert 'pg_advisory_xact_lock' in db.sql[0] and 'unnest' in db.sql[1]


@pytest.mark.parametrize('name', [k for k, v in TABLE_MAP.items() if v.get('history_once_per_observed_at')])
def test_flagged_tables_have_observed_at(name):
    cfg = TABLE_MAP[name]
    assert cfg['history'] and 'observed_at' in cfg['columns']
    assert 'current' not in cfg  # 有 current 的表要另想，不能整批略過

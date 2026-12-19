"""重算前的「該日是否完整」檢查（2026-12-17 船位 06-20、12-18 ISR 11-18 兩次重算後反而變少）。"""
from datetime import date

import pytest

from scripts import backfill_satellite_passes as bsp
from utils import day_coverage as dc


class _Cur:
    def __init__(self, first_minutes):
        self.first = first_minutes
        self.calls = []
        self.rowcount = 0
        self._row = None

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def execute(self, sql, params):
        self.calls.append((sql, params))
        if isinstance(params, dict):
            m = self.first.get(params["day"])
            self._row = None if m is None else (m,)
        else:  # refresh_isr / rebuild
            self._row = (1,)

    def fetchone(self):
        return self._row


class _Conn:
    def __init__(self, first_minutes):
        self.cur = _Cur(first_minutes)

    def cursor(self):
        return self.cur

    def commit(self):
        pass


# 11-18 的真實形狀：保留期清到台北 06:28，第一筆在 388 分鐘
FIRST = {"2026-11-18": 388.0, "2026-11-19": 6.0, "2026-11-20": 1.5}


def test_day_eroded_by_retention_is_incomplete():
    bad = dc.incomplete_days(_Conn(FIRST), "live.satellite_passes", "pass_start_utc",
                             dc.date_range(date(2026, 11, 17), date(2026, 11, 20)))
    assert bad == {date(2026, 11, 17): None, date(2026, 11, 18): 388.0}
    assert "2026-11-18（第一筆在 06:28）" in dc.describe(bad)
    assert "2026-11-17（整天沒資料）" in dc.describe(bad)


def test_backfill_skips_incomplete_days_by_default():
    days = bsp.recompute_days(_Conn(FIRST), date(2026, 11, 18), date(2026, 11, 20))
    assert days == [date(2026, 11, 19), date(2026, 11, 20)]


def test_backfill_include_incomplete_overrides():
    days = bsp.recompute_days(_Conn(FIRST), date(2026, 11, 18), date(2026, 11, 20), include_incomplete=True)
    assert days == [date(2026, 11, 18), date(2026, 11, 19), date(2026, 11, 20)]


def test_refresh_isr_days_calls_three_tiers_per_day():
    conn = _Conn({})
    n = bsp.refresh_isr_days(conn, [date(2026, 11, 19), date(2026, 11, 20)])
    assert n == 6
    tiers = [c[1][2] for c in conn.cur.calls]
    assert tiers == list(bsp.ISR_TIER_MODES) * 2


def test_identifier_must_be_plain():
    with pytest.raises(ValueError):
        dc.first_record_minutes(_Conn({}), "live.x; DROP TABLE y", "ts", date(2026, 1, 1))


def test_counties_range_includes_taipei_next_day():
    """UTC 終點日 16:00 後的過境 pass_date_tw 是隔天，counties 重算區間要含到 end+1。"""
    from datetime import datetime, timezone
    conn = _Conn({})
    bsp.update_counties_for_range(conn, datetime(2026, 11, 18, tzinfo=timezone.utc),
                                  datetime(2026, 11, 20, tzinfo=timezone.utc))
    assert conn.cur.calls[0][1] == (date(2026, 11, 18), date(2026, 11, 21))


def test_partial_group_backfill_keeps_pre_insert_coverage():
    """--groups 插入後 YAOGAN 把第一筆補回 00:10，不代表其他群也回來 → 沿用插入前結果。"""
    conn = _Conn({"2026-11-18": 10.0})  # 插入後量到的值：看似完整
    pre = {date(2026, 11, 18): 388.0}
    days = bsp.recompute_days(conn, date(2026, 11, 18), date(2026, 11, 18), pre_insert_bad=pre)
    assert days == []

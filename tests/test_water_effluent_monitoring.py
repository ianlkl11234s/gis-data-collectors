"""water_effluent_monitoring：擋掉未來時間的讀數（pulse-board #399）。

未來時間的那幾筆是 2027-01-02 環境部公開頁 wqx_p_57 的原值（民國 1161231 23:00／23:55）。
"""

from datetime import datetime, timedelta, timezone

import pytest

import collectors.water_effluent_monitoring as mod
from collectors.water_effluent_monitoring import (
    FUTURE_TOLERANCE, TAIPEI_TZ, WaterEffluentMonitoringCollector, parse_effluent_records, split_future,
)

NOW = datetime(2027, 1, 2, 13, 25, tzinfo=TAIPEI_TZ)


def rec(cno, m_date, m_time, desp="水溫", abbr="甲廠"):
    return {"cno": cno, "abbr": abbr, "dp_no": "D01", "desp": desp, "m_date": m_date, "m_time": m_time,
            "m_val": "0.0", "status": "正常值", "unit": "℃", "wgs84x": "23.75", "wgs84y": "120.59"}


FUTURE = [
    rec("P5500191", "1161231", "23:00", "化學需氧量", "合眾紙業股份有限公司林內廠"),
    rec("P5500191", "1161231", "23:55", "水溫", "合眾紙業股份有限公司林內廠"),
]


@pytest.fixture
def collect(monkeypatch):
    def run(by_code, now=NOW):
        class Clock(datetime):
            @classmethod
            def now(cls, tz=None):
                return now.astimezone(tz)
        monkeypatch.setattr(mod, "datetime", Clock)
        monkeypatch.setattr(mod, "fetch_pages", lambda _s, code, *_a, **_k: by_code.get(code, []))
        c = WaterEffluentMonitoringCollector.__new__(WaterEffluentMonitoringCollector)
        c._session = None
        return c.collect()
    return run


def test_future_readings_are_not_written_but_reported(collect, capsys):
    out = collect({"wqx_p_57": [*FUTURE, rec("P4600987", "1160102", "13:15")], "wqx_p_47": [rec("A1", "1160102", "13:20")]})
    assert {r["cno"] for r in out["data"]} == {"P4600987", "A1"}
    assert out["row_count"] == 2
    assert out["future_readings"] == {"count": 2, "facilities": [{
        "cno": "P5500191", "facility_name": "合眾紙業股份有限公司林內廠", "county": "雲林縣",
        "count": 2, "max_observed_at": "2027-12-31T23:55:00+08:00",
    }]}
    log = capsys.readouterr().out
    assert "不寫入 2 筆" in log and "P5500191" in log


def test_future_reading_does_not_hide_a_stale_county(collect):
    out = collect({"wqx_p_57": [*FUTURE, rec("P4600987", "1160102", "08:00")], "wqx_p_47": [rec("A1", "1160102", "13:20")]})
    assert out["stale_counties"] == ["雲林縣"]


def test_normal_run_reports_zero(collect, capsys):
    out = collect({"wqx_p_47": [rec("A1", "1160102", "13:20")]})
    assert out["future_readings"] == {"count": 0, "facilities": []}
    assert "未來" not in capsys.readouterr().out


def test_all_future_is_an_error_not_an_empty_success(collect):
    with pytest.raises(RuntimeError, match="future=2"):
        collect({"wqx_p_57": FUTURE})


@pytest.mark.parametrize("offset, written", [
    (timedelta(0), True),
    (FUTURE_TOLERANCE, True),
    (FUTURE_TOLERANCE + timedelta(minutes=1), False),
])
def test_tolerance_boundary(offset, written):
    t = NOW + offset
    rows = parse_effluent_records([rec("A1", f"{t.year - 1911}{t:%m%d}", f"{t:%H:%M}")], "wqx_p_47", "基隆市", NOW)
    kept, future = split_future(rows, NOW)
    assert (len(kept), len(future)) == ((1, 0) if written else (0, 1))


def test_midnight_and_new_year_in_taipei_time_are_kept():
    """跨日、跨年與時區：台灣 01-01 00:05 抓到前一天 23:55 與當天 00:00，抓取時間用 UTC 表示也一樣。"""
    fetched = datetime(2026, 12, 31, 16, 5, tzinfo=timezone.utc)
    rows = parse_effluent_records([rec("A1", "1151231", "23:55"), rec("A1", "1160101", "00:00")], "wqx_p_47", "基隆市", fetched)
    kept, future = split_future(rows, fetched)
    assert [r["observed_at"] for r in kept] == ["2026-12-31T23:55:00+08:00", "2027-01-01T00:00:00+08:00"]
    assert future == []

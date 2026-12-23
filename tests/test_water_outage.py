from datetime import datetime

import pytest

from collectors import water_outage as wo
from collectors.base import TAIPEI_TZ
from storage.supabase_tables import TABLE_MAP
from storage.supabase_writer import SupabaseWriter

NOW = datetime(2026, 12, 22, 12, 30, tzinfo=TAIPEI_TZ)


def case(no="1", homes="100", county="苗栗縣", start="2026-12-22 08:00:00", end="2026-12-22 18:00:00", kind="計畫性"):
    return {"案件編號": no, "案件日期時間": start, "恢復日期時間": end, "影響戶數": homes, "影響縣市": county, "案件類型": kind}


def test_only_active_cases_and_dedup():
    s = wo.summarize([
        case("1"), case("1", homes="120"), case("2", homes="50", county="屏東縣", kind="臨時性"),
        case("3", start="2026-12-22 13:00:00"), case("4", end="2026-12-22 12:30:00"),
    ], NOW)
    assert (s["cases"], s["planned_cases"], s["households"], s["unlisted_cases"]) == (2, 1, 170, 0)
    assert s["by_county"] == {"苗栗縣": {"cases": 1, "households": 120}, "屏東縣": {"cases": 1, "households": 50}}
    assert s["observed_hour"] == "2026-12-22T12:00:00+08:00"


def test_unlisted_and_cross_county_households_are_not_invented():
    s = wo.summarize([case("1", homes="null"), case("2", homes="80", county="苗栗縣,新竹縣")], NOW)
    assert (s["households"], s["unlisted_cases"]) == (80, 1)
    assert s["by_county"]["苗栗縣"] == {"cases": 2, "households": 0}
    assert s["by_county"]["新竹縣"] == {"cases": 1, "households": 0}


class Resp:
    def __init__(self, body): self.body = body
    def raise_for_status(self): pass
    def json(self): return self.body


def collector(body):
    c = wo.WaterOutageCollector.__new__(wo.WaterOutageCollector)
    c._session = type("S", (), {"get": staticmethod(lambda *a, **k: Resp(body))})()
    return c


def test_empty_list_is_zero_but_bad_format_fails():
    assert collector([]).collect()["data"][0]["cases"] == 0
    for bad in ({"error": 1}, [{"x": 1}], [case(start="115/12/22")]):
        with pytest.raises(ValueError):
            collector(bad).collect()


def test_mixed_valid_and_malformed_times_rejects_whole_batch():
    rows = [case("1", start="115/12/22"), case("2")]
    with pytest.raises(ValueError):
        collector(rows).collect()


def test_transform_matches_table_columns():
    result = {"data": [wo.summarize([case()], NOW)]}
    rows = SupabaseWriter._transform_water_outage(None, result, NOW)
    assert list(rows[0]) == TABLE_MAP["water_outage"]["columns"]
    assert TABLE_MAP["water_outage"]["upsert_strategy"] == "do_nothing"

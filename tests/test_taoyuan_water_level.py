from datetime import datetime
from unittest.mock import MagicMock

import pytest

from collectors import taoyuan_water_level as tw
from collectors.base import TAIPEI_TZ
from storage.supabase_tables import TABLE_MAP
from storage.supabase_writer import SupabaseWriter

NOW = datetime(2026, 12, 22, 13, 45, tzinfo=TAIPEI_TZ)


def row(sid="DR0-403", level="0.09", at="2026-12-22 13:40:00", lon="121.26191", red="3.5", yellow="0"):
    return (f"<DATA><DATATIME>{at}</DATATIME><LON>{lon}</LON><LAT>24.994153</LAT><STATION>黃厝橋水位</STATION>"
            f"<STATION_ID>{sid}</STATION_ID><TOWN>蘆竹區</TOWN><WATERHEIGHT_M>{level}</WATERHEIGHT_M>"
            f"<PHOTO_PATH></PHOTO_PATH><RedAlertLevel>{red}</RedAlertLevel><YellowAlertLevel>{yellow}</YellowAlertLevel></DATA>")


def xml(*rows):
    return ('<?xml version="1.0" encoding="UTF-8"?><ROOT>' + "".join(rows) + "</ROOT>").encode()


def test_alert_zero_is_unset_but_level_zero_is_kept():
    stations, readings = tw.parse(xml(row(level="0")), NOW)
    assert (stations[0]["yellow_alert_m"], stations[0]["red_alert_m"]) == (None, 3.5)
    assert readings == [{"observed_at": "2026-12-22T13:40:00+08:00", "station_id": "DR0-403", "water_level_m": 0.0}]


def test_missing_values_are_not_invented():
    stations, readings = tw.parse(xml(
        row("A"), row("B", level=""), row("C", at="壞"), row("D", lon=""), row("E", at="2026-12-23 13:40:00"),
        row("F", level="NaN"), row("G", at="2026-12-21 04:30:00")), NOW)
    assert [s["station_id"] for s in stations] == ["A", "B", "C", "E", "F", "G"]
    assert [r["station_id"] for r in readings] == ["A", "G"]
    assert readings[1]["observed_at"] == "2026-12-21T04:30:00+08:00"  # 停更的站保留自己的時間


@pytest.mark.parametrize("body", [xml(), xml(row(level="")), xml("<OTHER/>")])
def test_format_change_fails(body):
    with pytest.raises(ValueError):
        tw.parse(body, NOW)


def test_station_write_failure_keeps_readings():
    c = tw.TaoyuanWaterLevelCollector.__new__(tw.TaoyuanWaterLevelCollector)
    c._fetch = lambda: xml(row())
    c.supabase_writer = MagicMock()
    c.supabase_writer._upsert_taoyuan_water_stations.side_effect = RuntimeError("x")
    out = c.collect()
    assert out["count"] == 1
    assert "_collector_error" in out


def test_transform_matches_table_columns():
    _, readings = tw.parse(xml(row()), NOW)
    rows = SupabaseWriter._transform_taoyuan_water_level(None, {"data": readings}, NOW)
    m = TABLE_MAP["taoyuan_water_level"]
    assert list(rows[0]) == m["columns"] and m["upsert_strategy"] == "do_nothing"

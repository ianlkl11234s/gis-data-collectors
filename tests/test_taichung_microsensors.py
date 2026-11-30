"""taichung_microsensors：臺中市微型感測（data.gov.tw 152428）欄位對應、台灣時間、上游凍結守門。

fixture 是 2026-11-30 14:10（台北）實際回應的 4 筆（前 3 筆＋該輪最舊一筆）。
"""

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import MagicMock

from collectors.taichung_microsensors import TaichungMicroSensorCollector
from storage.supabase_writer import SupabaseWriter

TAIPEI = timezone(timedelta(hours=8))
FIXTURE = json.loads((Path(__file__).parent / "fixtures" / "taichung_microsensors_sample.json").read_text())
NOW = datetime(2026, 11, 30, 14, 10, tzinfo=TAIPEI)


def _collector(feeds: list[dict]) -> TaichungMicroSensorCollector:
    c = TaichungMicroSensorCollector.__new__(TaichungMicroSensorCollector)
    c.outlier_pm25 = 500.0
    c.max_age_min = 60
    c._fetch_lass = MagicMock(return_value=feeds)
    return c


def test_maps_real_fields_and_marks_taipei_time():
    result = _collector(FIXTURE).collect(now=NOW)

    assert result["upstream_stale"] is False
    assert len(result["data"]) == 4
    r = result["data"][0]
    assert r["device_id"] == "GR0218"
    assert r["source"] == "taichung"
    assert r["site_name"] == "科雅六路-01"
    assert r["area"] == "臺中市大雅區"
    assert (r["latitude"], r["longitude"]) == (24.215, 120.614)
    assert (r["pm25"], r["temperature"], r["humidity"]) == (14.99, 26.4, 100.0)
    # 無時區的 Time 是台灣時間：寫入前要帶 +08:00，否則 timestamptz 依 session 時區可能差 8 小時
    assert r["observed_at"] == "2026-11-30T13:59:44+08:00"
    assert datetime.fromisoformat(r["observed_at"]) == datetime(2026, 11, 30, 5, 59, 44, tzinfo=timezone.utc)
    # 上游沒有 PM10／PM1：NULL，不是 0
    assert r["pm10"] is None and r["pm1"] is None
    assert result["_upstream_max_at"].startswith("2026-11-30T13:59:44+08:00")


def test_writer_rows_keep_source_offset_and_nulls():
    result = _collector(FIXTURE).collect(now=NOW)
    w = SupabaseWriter.__new__(SupabaseWriter)
    rows = SupabaseWriter.TRANSFORMERS["taichung_microsensors"](w, result, NOW)

    assert len(rows) == 4
    assert {r["source"] for r in rows} == {"taichung"}
    assert rows[0]["observed_at"].endswith("+08:00")
    assert rows[0]["pm10"] is None and rows[0]["pm1"] is None
    assert rows[0]["geom"] == "SRID=4326;POINT(120.614 24.215)"


def test_frozen_upstream_writes_nothing():
    later = NOW + timedelta(hours=3)
    result = _collector(FIXTURE).collect(now=later)

    assert result["data"] == []
    assert result["upstream_stale"] is True
    assert result["_upstream_max_at"].startswith("2026-11-30T13:59:44+08:00")
    assert "_collector_error" not in result


def test_single_unparseable_time_is_dropped_not_backfilled():
    feeds = [dict(FIXTURE[0]), dict(FIXTURE[1], Time="")]
    result = _collector(feeds).collect(now=NOW)

    assert [r["device_id"] for r in result["data"]] == ["GR0218"]
    assert result["total_sensors"] == 1


def test_all_unparseable_time_is_parse_failure():
    feeds = [dict(f, Time="bad") for f in FIXTURE]
    result = _collector(feeds).collect(now=NOW)

    assert result["data"] == []
    assert result["_parse"] is False
    assert "_collector_error" in result


def test_missing_coordinates_and_outliers_are_skipped():
    feeds = [dict(FIXTURE[0], CoordinateLatitude=""), dict(FIXTURE[1], **{"PM2.5": "999"}), FIXTURE[2]]
    result = _collector(feeds).collect(now=NOW)

    assert [r["device_id"] for r in result["data"]] == [FIXTURE[2]["Device"]]


def test_zero_humidity_sentinel_becomes_null():
    feeds = [dict(FIXTURE[0], Temp="0", Hum="0"), dict(FIXTURE[1], Hum="0"), FIXTURE[2]]
    result = _collector(feeds).collect(now=NOW)
    a, b, c = result["data"]

    assert a["temperature"] is None and a["humidity"] is None   # 沒有溫濕度元件
    assert b["temperature"] == float(FIXTURE[1]["Temp"]) and b["humidity"] is None
    assert c["humidity"] == float(FIXTURE[2]["Hum"])

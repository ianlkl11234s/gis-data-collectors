"""air_quality_microsensors 上游凍結守門（COL-MICRO-1）。

2026-09-01 16:25 UTC 起 LASS last-all-airbox.json 整份停在同一版仍回 200，collector 每 5 分鐘把
同一批舊讀值寫進 DB，前端把三個月前的讀值當即時顯示。上游最新觀測太舊時要不寫 DB，並把上游時間交給執行收據。
"""

from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock

from collectors.air_quality_microsensors import AirQualityMicroSensorCollector

TAIPEI = timezone(timedelta(hours=8))


def _feed(ts: str, device: str = "74DA38F7C64C") -> dict:
    return {"device_id": device, "gps_lat": 24.97, "gps_lon": 121.392, "s_d0": 12.0,
            "SiteName": "test", "area": "new_taipei", "app": "AirBox", "timestamp": ts}


def _collector(feeds: list[dict]) -> AirQualityMicroSensorCollector:
    c = AirQualityMicroSensorCollector.__new__(AirQualityMicroSensorCollector)
    c.outlier_pm25 = 500.0
    c.max_age_min = 60
    c._fetch_lass = MagicMock(return_value=feeds)
    return c


NOW = datetime(2026, 11, 30, 12, 38, tzinfo=TAIPEI)  # = 04:38Z


def test_frozen_upstream_writes_nothing_and_reports_upstream_time():
    c = _collector([_feed("2026-09-01T16:08:24Z"), _feed("2026-09-01T14:14:59Z", "B")])

    result = c.collect(now=NOW)

    assert result["data"] == []
    assert result["upstream_stale"] is True
    assert result["_upstream_max_at"].startswith("2026-09-01T16:08:24")
    assert result["upstream_age_min"] > 60 * 24 * 80
    assert "_collector_error" not in result  # 上游凍結不是收集失敗；靠停更告警發現


def test_fresh_upstream_writes_all_records():
    c = _collector([_feed("2026-11-30T04:35:00Z"), _feed("2026-11-30T01:00:00Z", "B")])

    result = c.collect(now=NOW)

    assert len(result["data"]) == 2  # 整份判斷，個別較舊的點照寫
    assert result["upstream_stale"] is False
    assert result["_upstream_max_at"].startswith("2026-11-30T04:35:00")


def test_unparseable_timestamps_are_a_parse_failure():
    c = _collector([_feed("not-a-time"), _feed("", "B")])

    result = c.collect(now=NOW)

    assert result["data"] == []
    assert result["_parse"] is False
    assert "_collector_error" in result


def test_empty_feed_keeps_old_behaviour():
    c = _collector([])

    result = c.collect(now=NOW)

    assert result["data"] == []
    assert "_collector_error" not in result
    assert "_upstream_max_at" not in result

"""地震事件 occurred_at：CWA 的 OriginTime 不帶時區（台灣時間），寫入時要補 +08:00。

不連 DB：直接驗 _transform_earthquake／_transform_earthquake_catalog 產出的列。
"""
from __future__ import annotations

from datetime import datetime, timezone

import pytest

from collectors.earthquake_common import with_taipei_tz
from storage.supabase_writer import SupabaseWriter

TS = datetime(2026, 11, 30, 5, 0, tzinfo=timezone.utc)


@pytest.mark.parametrize("raw, expected", [
    ("2026-11-30 12:34:56", "2026-11-30 12:34:56+08:00"),
    ("2026-11-30T12:34:56", "2026-11-30 12:34:56+08:00"),
    ("2026-11-30 12:34:56+08:00", "2026-11-30 12:34:56+08:00"),
    ("2026-11-30T04:34:56Z", "2026-11-30T04:34:56Z"),
    ("2026-11-30T04:34:56+00:00", "2026-11-30T04:34:56+00:00"),
    ("", ""),
    (None, None),
    ("not-a-time", "not-a-time"),
])
def test_with_taipei_tz(raw, expected):
    assert with_taipei_tz(raw) == expected


def test_felt_event_occurred_at_gets_taipei_offset():
    data = {'felt_reports': [{
        'event_id': 'e1', 'magnitude_value': 5.0, 'epicenter_latitude': 24.0,
        'epicenter_longitude': 121.5, 'origin_time': '2026-11-30 12:34:56',
    }]}
    rows = SupabaseWriter._transform_earthquake(None, {'data': data}, TS)
    assert rows[0]['occurred_at'] == '2026-11-30 12:34:56+08:00'


def test_felt_event_with_tz_untouched():
    data = {'felt_reports': [{'event_id': 'e2', 'origin_time': '2026-11-30T04:34:56+00:00'}]}
    rows = SupabaseWriter._transform_earthquake(None, {'data': data}, TS)
    assert rows[0]['occurred_at'] == '2026-11-30T04:34:56+00:00'


def test_missing_origin_time_falls_back_to_collected_ts():
    rows = SupabaseWriter._transform_earthquake(None, {'data': {'felt_reports': [{'event_id': 'e3'}]}}, TS)
    assert rows[0]['occurred_at'] == TS.isoformat()  # 已帶時區，不動


def test_catalog_occurred_at_gets_taipei_offset():
    result = {'data': [{'event_id': 'c1', 'origin_time': '2026-11-30 12:34:56', 'latitude': 24.0, 'longitude': 121.5}]}
    rows = SupabaseWriter._transform_earthquake_catalog(None, result, TS)
    assert rows[0]['occurred_at'] == '2026-11-30 12:34:56+08:00'

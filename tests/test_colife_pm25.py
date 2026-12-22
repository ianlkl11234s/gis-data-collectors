"""colife_pm25：欄位對應、略過規則、分頁、只寫 current 表。

fixture 是 2026-12-22 14:05（台北）實際回應裁出的 6 筆：3 筆正常（含臺中 1 筆）、
沒有觀測 1 筆、經緯顛倒 1 筆、PM2.5 531.37（超過上限）1 筆。
"""

import copy
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from collectors.colife_pm25 import COLIFE_URL, ColifePm25Collector
from storage.current_upsert import build_current_upsert_sql
from storage.supabase_tables import TABLE_MAP
from storage.supabase_writer import SupabaseWriter

TAIPEI = timezone(timedelta(hours=8))
FIXTURE = json.loads((Path(__file__).parent / "fixtures" / "colife_pm25_page.json").read_text())
NOW = datetime(2026, 12, 22, 14, 10, tzinfo=TAIPEI)


def _resp(payload):
    r = MagicMock()
    r.json.return_value = payload
    return r


def _collector(*pages) -> ColifePm25Collector:
    c = ColifePm25Collector.__new__(ColifePm25Collector)
    c.outlier_pm25, c.max_age_min, c.max_pages = 500.0, 60, 5
    c._session = MagicMock()
    c._session.get.side_effect = [_resp(p) for p in pages]
    return c


def _item(**obs):
    item = copy.deepcopy(FIXTURE["value"][0])
    item["Observations"][0].update(obs)
    return item


def test_maps_real_fields_and_counts_skips():
    result = _collector(FIXTURE).collect(now=NOW)

    assert result["total_sensors"] == 3 and result["raw_count"] == 6
    assert result["skipped"] == {"no_observation": 1, "no_coord": 1, "pm25_out_of_range": 1}
    r = result["data"][0]
    assert r["device_id"] == "10599081243"
    assert r["device_name"] == "TW250104A0104297"
    assert r["source"] == "colife_epa"
    assert r["area"] == "桃園市觀音區"
    assert r["site_name"] == "觀音工業區"
    assert (r["latitude"], r["longitude"]) == (25.051176, 121.1173)
    assert r["pm25"] == 8.47
    assert datetime.fromisoformat(r["observed_at"]) == datetime(2026, 12, 22, 6, 0, 20, tzinfo=timezone.utc)
    assert result["_upstream_max_at"]


@pytest.mark.parametrize("obs,reason", [
    ({"result": -1}, "pm25_out_of_range"),
    ({"result": "NaN"}, "pm25_out_of_range"),
    ({"phenomenonTime": "bad"}, "bad_time"),
    ({"phenomenonTime": "2026-12-22T06:00:00"}, "bad_time"),  # 沒時區不猜
    ({"phenomenonTime": "2026-12-01T00:00:00Z"}, "older_than_7d"),
    ({"phenomenonTime": "2027-01-01T00:00:00Z"}, "future_time"),
])
def test_bad_rows_are_skipped(obs, reason):
    page = {"value": [FIXTURE["value"][1], _item(**obs)]}
    result = _collector(page).collect(now=NOW)
    assert result["total_sensors"] == 1
    assert result["skipped"] == {reason: 1}


def test_missing_value_stays_null_not_zero():
    result = _collector({"value": [_item(result=None)]}).collect(now=NOW)
    assert result["data"][0]["pm25"] is None


def test_follows_same_host_next_link():
    nxt = COLIFE_URL + "?$skip=3"
    c = _collector({"value": FIXTURE["value"][:1], "@iot.nextLink": nxt}, {"value": FIXTURE["value"][1:2]})
    assert c.collect(now=NOW)["total_sensors"] == 2
    assert c._session.get.call_args_list[1].args[0] == nxt


@pytest.mark.parametrize("link", ["https://evil.example/x", "http://sta.colife.org.tw/x"])
def test_foreign_or_insecure_next_link_fails_whole_run(link):
    c = _collector({"value": FIXTURE["value"][:1], "@iot.nextLink": link})
    with pytest.raises(RuntimeError, match="nextLink"):
        c.collect(now=NOW)


def test_page_failure_and_page_cap_fail_whole_run():
    nxt = COLIFE_URL + "?$skip=1"
    c = _collector({"value": FIXTURE["value"][:1], "@iot.nextLink": nxt})
    bad = MagicMock()
    bad.raise_for_status.side_effect = RuntimeError("503")
    c._session.get.side_effect = [_resp({"value": FIXTURE["value"][:1], "@iot.nextLink": nxt}), bad]
    with pytest.raises(RuntimeError, match="503"):
        c.collect(now=NOW)

    c = _collector(*[{"value": [], "@iot.nextLink": nxt}] * 5)
    with pytest.raises(RuntimeError, match="上限"):
        c.collect(now=NOW)


def test_frozen_upstream_writes_nothing():
    result = _collector(FIXTURE).collect(now=NOW + timedelta(hours=3))
    assert result["data"] == [] and result["upstream_stale"] is True


def test_writer_upserts_current_only_with_composite_key():
    result = _collector(FIXTURE).collect(now=NOW)
    w = SupabaseWriter.__new__(SupabaseWriter)
    rows = SupabaseWriter.TRANSFORMERS["colife_pm25"](w, result, NOW)
    cfg = TABLE_MAP["colife_pm25"]
    assert "history" not in cfg
    assert set(rows[0]) == set(cfg["columns"])
    assert rows[0]["geom"] == "SRID=4326;POINT(121.1173 25.051176)"
    sql = build_current_upsert_sql(cfg["current"], cfg["columns"], cfg["current_key"])
    assert "ON CONFLICT (source,device_id) DO UPDATE SET device_name=" in sql
    assert "source=EXCLUDED" not in sql and "device_id=EXCLUDED" not in sql
    assert "colife_pm25" in SupabaseWriter.NO_BUFFER_COLLECTORS


def test_write_to_db_sends_every_row_to_current(monkeypatch):
    """複合鍵批內去重不能把整批丟掉，也不能寫 history。"""
    import storage.supabase_writer as sw

    calls = []
    monkeypatch.setattr(sw, "execute_values", lambda cur, sql, values, **kw: calls.append((sql, values)))
    w = SupabaseWriter.__new__(SupabaseWriter)
    w._txn = MagicMock()
    result = _collector(FIXTURE).collect(now=NOW)
    rows = SupabaseWriter.TRANSFORMERS["colife_pm25"](w, result, NOW)

    assert w._write_to_db(MagicMock(), "colife_pm25", rows + rows[:1], NOW) == (None, "append")
    assert len(calls) == 1
    assert calls[0][0].startswith("INSERT INTO live.micro_sensor_current ")
    assert len(calls[0][1]) == 3

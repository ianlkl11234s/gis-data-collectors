"""pelyr_vessels：欄位對應、略過規則、截斷切格、呼叫上限、只寫 current 表。船位為虛構。"""
import copy
from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock

import pytest

import config
from collectors.pelyr_vessels import MIN_CALL_GAP_SEC, SEED_BOXES, PelyrVesselsCollector, normalize, split_box
from storage.supabase_tables import TABLE_MAP
from storage.supabase_writer import SupabaseWriter

NOW = datetime(2026, 12, 24, 4, 0, tzinfo=timezone.utc)
VESSEL = {
    "mmsi": 431000001,
    "position": {"lat": 35.1, "lon": 139.7, "sog": 0.0, "cog": 32.7, "heading": None, "nav_status": 0,
                 "ts": "2026-12-24T03:58:25Z", "license": "1", "plausibility": "high"},
    "static": {"name": " TEST MARU ", "type": 70, "imo": 0, "callsign": "TEST1", "dest": None, "length": 0},
}


def vessel(mmsi=431000001, **pos):
    v = copy.deepcopy(VESSEL)
    v["mmsi"] = mmsi
    v["position"].update(pos)
    return v


def collector(monkeypatch, *pages):
    monkeypatch.setattr(config, "PELYR_API_KEY", "test")
    c = PelyrVesselsCollector.__new__(PelyrVesselsCollector)
    c._sleep, c._last_call, c._session = MagicMock(), None, MagicMock()
    c._session.get.side_effect = [MagicMock(json=MagicMock(return_value=p)) for p in pages]
    return c


def page(*vs, truncated=False):
    return {"vessels": list(vs), "truncated": truncated}


def test_zero_speed_is_kept_and_missing_stays_none():
    row, why = normalize(VESSEL, NOW)
    assert why == "ok"
    assert row["speed_knots"] == 0.0 and row["nav_status"] == 0  # 0 是真的 0
    assert row["heading_deg"] is None and row["imo"] is None and row["length_m"] is None  # 沒填不可變 0
    assert row["ship_name"] == "TEST MARU" and row["mmsi"] == "431000001"


@pytest.mark.parametrize("v,why", [
    (vessel(4310000), "not_vessel"), (vessel(992351000), "not_vessel"),
    (vessel(lat=None), "no_coord"), (vessel(lat=91), "no_coord"), (vessel(ts=None), "bad_time"),
    (vessel(ts="2026-12-24T02:00:00Z"), "out_of_window"), (vessel(ts="2026-12-24T05:00:00Z"), "out_of_window"),
])
def test_skips(v, why):
    assert normalize(v, NOW) == (None, why)


def test_ais_not_available_codes_become_none():
    row, _ = normalize(vessel(sog=102.3, cog=360, heading=511), NOW)
    assert row["speed_knots"] is None and row["course_deg"] is None and row["heading_deg"] is None


def test_split_covers_box_exactly():
    assert split_box((0, 0, 4, 2)) == [(0, 0, 2, 2), (2, 0, 4, 2)]
    assert split_box((0, 0, 2, 4)) == [(0, 0, 2, 2), (0, 2, 2, 4)]


def test_truncated_box_is_split_and_newest_position_wins(monkeypatch):
    old, new = vessel(ts="2026-12-24T03:50:00Z"), vessel(ts="2026-12-24T03:59:00Z")
    c = collector(monkeypatch, page(new, truncated=True), page(old), page(vessel(431000002)), page(), page())
    r = c.collect(now=NOW)
    assert r["calls"] == 5 and r["truncated_boxes"] == [] and r["vessel_count"] == 2
    assert {x["mmsi"]: x["observed_at"] for x in r["data"]}["431000001"].startswith("2026-12-24T03:59")
    boxes = [k.kwargs["params"]["bbox"] for k in c._session.get.call_args_list]
    assert boxes[3:] == [",".join(f"{x:g}" for x in b) for b in split_box(SEED_BOXES[0])]
    assert c._sleep.call_count == 4  # 第一次不等，之後每次都等
    assert all(0 < k.args[0] <= MIN_CALL_GAP_SEC for k in c._sleep.call_args_list)


def test_call_cap_reports_incomplete_boxes(monkeypatch):
    monkeypatch.setattr(config, "PELYR_VESSELS_MAX_CALLS", 4)
    c = collector(monkeypatch, *[page(VESSEL, truncated=True)] * 4)
    r = c.collect(now=NOW)
    assert r["calls"] <= 4 and len(r["truncated_boxes"]) == r["calls"]


def test_error_or_empty_fails_the_run(monkeypatch):
    with pytest.raises(RuntimeError, match="沒有可用船位"):
        collector(monkeypatch, page(), page(), page()).collect(now=NOW)
    with pytest.raises(RuntimeError, match="格式不對"):
        collector(monkeypatch, {"vessels": []}).collect(now=NOW)
    c = collector(monkeypatch)
    c._session.get.side_effect = [MagicMock(raise_for_status=MagicMock(side_effect=RuntimeError("429")))]
    with pytest.raises(RuntimeError, match="429"):
        c.collect(now=NOW)


def test_round_fits_in_interval():
    assert config.PELYR_VESSELS_MAX_CALLS * MIN_CALL_GAP_SEC < config.PELYR_VESSELS_INTERVAL * 60


def test_writer_columns_match_and_never_replays(monkeypatch):
    r = collector(monkeypatch, page(VESSEL), page(), page()).collect(now=NOW)
    ts = NOW + timedelta(minutes=1)
    rows = SupabaseWriter.TRANSFORMERS["pelyr_vessels"](SupabaseWriter.__new__(SupabaseWriter), r, ts)
    cfg = TABLE_MAP["pelyr_vessels"]
    assert "history" not in cfg and set(rows[0]) == set(cfg["columns"])
    assert rows[0]["geom"] == "SRID=4326;POINT(139.7 35.1)"
    assert "pelyr_vessels" in SupabaseWriter.NO_BUFFER_COLLECTORS


# ── 暫時性失敗重試（Codex review PR #320）──
import requests  # noqa: E402


def _http_error(code, retry_after=None):
    resp = MagicMock(status_code=code, headers={"Retry-After": retry_after} if retry_after else {})
    return requests.HTTPError(f"{code}", response=resp)


def _bad(exc):
    return MagicMock(raise_for_status=MagicMock(side_effect=exc))


def _ok(p):
    return MagicMock(json=MagicMock(return_value=p))


def _seq(monkeypatch, *responses):
    c = collector(monkeypatch)
    c._session.get.side_effect = list(responses)
    return c


@pytest.mark.parametrize("exc", [requests.Timeout("t"), requests.ConnectionError("c"), _http_error(503), _http_error(429)])
def test_transient_failure_is_retried_and_counts_toward_budget(monkeypatch, exc):
    c = _seq(monkeypatch, _bad(exc), _ok(page(VESSEL)), _ok(page()), _ok(page()))
    r = c.collect(now=NOW)
    assert r["calls"] == 4 and r["vessel_count"] == 1  # 重試那次也算額度
    assert c._session.get.call_count == 4
    assert all(k.args[0] >= 0 for k in c._sleep.call_args_list)


def test_retry_respects_gap_and_retry_after(monkeypatch):
    c = _seq(monkeypatch, _bad(_http_error(429, "50")), _ok(page(VESSEL)), _ok(page()), _ok(page()))
    c.collect(now=NOW)
    waits = [k.args[0] for k in c._sleep.call_args_list]
    assert waits[0] == 50 and all(w >= 1 for w in waits[:1])  # Retry-After 大於間隔剩餘時照辦
    c2 = _seq(monkeypatch, _bad(_http_error(429, "1")), _ok(page(VESSEL)), _ok(page()), _ok(page()))
    c2.collect(now=NOW)
    # Retry-After 小於間隔：仍至少等到 31 秒間隔（time.monotonic 幾乎沒走）
    assert c2._sleep.call_args_list[0].args[0] > 25


def test_retries_are_bounded_then_raise(monkeypatch):
    c = _seq(monkeypatch, *[_bad(requests.Timeout("t"))] * 5)
    with pytest.raises(requests.Timeout):
        c.collect(now=NOW)
    assert c._session.get.call_count == 3  # 1 次 + 2 次重試


def test_non_transient_status_is_not_retried(monkeypatch):
    c = _seq(monkeypatch, _bad(_http_error(401)), _ok(page()))
    with pytest.raises(requests.HTTPError):
        c.collect(now=NOW)
    assert c._session.get.call_count == 1


def test_retries_never_exceed_total_call_budget(monkeypatch):
    monkeypatch.setattr(config, "PELYR_VESSELS_MAX_CALLS", 3)
    # 預算 3、佇列還有 2 格 → 第一格只能打 1 次（不准重試吃掉後面格子的額度）
    c = _seq(monkeypatch, _bad(requests.Timeout("t")), _ok(page()), _ok(page()))
    with pytest.raises(requests.Timeout):
        c.collect(now=NOW)
    assert c._session.get.call_count == 1


def test_collect_timeout_covers_worst_case():
    from collectors.pelyr_vessels import RETRY_AFTER_CAP_SEC, PelyrVesselsCollector as P
    worst = config.PELYR_VESSELS_MAX_CALLS * (max(MIN_CALL_GAP_SEC, RETRY_AFTER_CAP_SEC) + config.REQUEST_TIMEOUT)
    assert P.COLLECT_TIMEOUT >= worst

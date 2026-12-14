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


# ── review 2026-12-01（#238／#239）────────────────────────────────

def _allow_loopback(monkeypatch):
    """conftest 擋所有對外連線；這裡只為本機測試 server 還原 send／connect。"""
    import socket
    import sys
    import requests
    conftest = sys.modules["tests.conftest"] if "tests.conftest" in sys.modules else sys.modules["conftest"]
    monkeypatch.setattr(requests.sessions.Session, "send", conftest._ORIGINAL_HTTP_SEND)
    monkeypatch.setattr(socket.socket, "connect", conftest._ORIGINAL_SOCKET_CONNECT)


def _serve(statuses):
    """本機 HTTP server：依序回傳 statuses（200 回 JSON 陣列）。回 (url, hits, shutdown)。"""
    import json
    import threading
    from http.server import BaseHTTPRequestHandler, HTTPServer

    hits = []

    class H(BaseHTTPRequestHandler):
        def do_GET(self):
            code = statuses[min(len(hits), len(statuses) - 1)]
            hits.append(code)
            body = json.dumps([{"ok": 1}]).encode()
            self.send_response(code)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *a):
            pass

    srv = HTTPServer(("127.0.0.1", 0), H)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return f"http://127.0.0.1:{srv.server_port}/x", hits, srv.shutdown


def test_taichung_fetch_retries_transient_5xx_then_succeeds(monkeypatch):
    import time
    from collectors import taichung_microsensors as tc
    monkeypatch.setattr(time, "sleep", lambda s: None)
    _allow_loopback(monkeypatch)
    url, hits, stop = _serve([503, 502, 200])
    try:
        monkeypatch.setattr(tc, "TAICHUNG_URL", url)
        c = tc.TaichungMicroSensorCollector()
        assert c._fetch_lass() == [{"ok": 1}]
    finally:
        stop()
    assert hits == [503, 502, 200]


def test_fetch_retry_is_bounded_and_final_failure_still_raises(monkeypatch):
    import time
    import pytest
    import requests
    from collectors import taichung_microsensors as tc
    monkeypatch.setattr(time, "sleep", lambda s: None)
    _allow_loopback(monkeypatch)
    url, hits, stop = _serve([503])
    try:
        monkeypatch.setattr(tc, "TAICHUNG_URL", url)
        c = tc.TaichungMicroSensorCollector()
        with pytest.raises(requests.HTTPError):
            c._fetch_lass()
    finally:
        stop()
    assert len(hits) == 3  # 1 次 + 2 次重試，不無限重試


def test_stale_upstream_round_is_not_a_success_for_staleness_alert(monkeypatch):
    """從沒寫入過（fresh deployment）又碰到凍結上游：不可被 mark_success 當成健康。"""
    from collectors.base import BaseCollector
    from utils import alerting

    marks = []
    monkeypatch.setattr(alerting, "mark_success", lambda name, now=None: marks.append(name))
    monkeypatch.setattr("collectors.base.notify_success", lambda *a, **k: None)

    c = AirQualityMicroSensorCollector.__new__(AirQualityMicroSensorCollector)
    c.outlier_pm25 = 500.0
    c.max_age_min = 60
    c.storage = MagicMock()
    c.supabase_writer = None
    c.last_run = c.last_success_at = None
    c.run_count = c.error_count = c.consecutive_errors = 0
    c.should_persist_local = lambda: False
    c.require_db_write = lambda: False
    c._fetch_lass = MagicMock(return_value=[_feed("2026-09-01T16:25:00Z")])  # 數月前
    out = BaseCollector.run(c)
    assert out["upstream_stale"] is True and "error" not in out
    assert marks == []

    c._fetch_lass = MagicMock(return_value=[_feed(datetime.now(timezone.utc).isoformat())])
    out = BaseCollector.run(c)
    assert out["upstream_stale"] is False
    assert marks == [c.name]

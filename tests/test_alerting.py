"""告警分級狀態機（utils/alerting.py）

背景：2026-11-08 盤點，Telegram 每天 15–60 則、多半是「單次瞬斷」「全綠也送」。
新規則：🔴 開始一次、恢復一次；🟡 只進日報；瞬斷不送。
2026-11-09：收集器失敗本身不發即時訊息（只進 🟡 日報）；🔴 改由「太久沒新資料」觸發
（update_staleness，見 tests/test_staleness_watch.py）。
"""

import json
from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock

import pytest

import config
from collectors.base import BaseCollector
from utils import alerting

TPE = timezone(timedelta(hours=8))
T0 = datetime(2026, 11, 8, 10, 0, tzinfo=TPE)


@pytest.fixture
def sent(monkeypatch):
    out = []
    monkeypatch.setattr(alerting, "_sender", lambda text: out.append(text) or True)
    monkeypatch.setattr(config, "CONSECUTIVE_ERROR_THRESHOLD", 3)
    monkeypatch.setattr(config, "ALERT_MIN_DURATION_MIN", 15)
    monkeypatch.setattr(config, "ALERT_DAILY_INTERVAL_MIN", 360)
    monkeypatch.setattr(config, "ALERT_DAILY_N", 2)
    monkeypatch.setattr(config, "ALERT_STILL_DOWN_HOURS", 24)
    monkeypatch.setattr(config, "ALERT_OVERRIDES", "news_events:6:60")
    return out


def fail_until(name, interval, start, n, step_min=None):
    """每 step_min 分鐘失敗一次，共 n 次；回傳最後一次的時間。"""
    step = timedelta(minutes=step_min or interval)
    t = start
    for i in range(n):
        t = start + step * i
        alerting.collector_failed(name, "HTTP 401 金鑰被拒", interval_minutes=interval, now=t)
    return t


# ── 收集器失敗：不發即時訊息，達門檻只進 🟡 日報 ───────────

def test_fast_collector_needs_n_and_15_minutes(sent):
    # 2 分鐘級：第 3 次（4 分鐘）還不到 15 分鐘 → 仍是 failing
    fail_until("bus", 2, T0, 3)
    assert alerting.load_state()["entries"]["collector:bus"]["state"] == "failing"
    # 第 9 次（16 分鐘）才進 alerting，而且是 🟡、不送訊息
    fail_until("bus", 2, T0 + timedelta(minutes=6), 6)
    entry = alerting.load_state()["entries"]["collector:bus"]
    assert entry["state"] == "alerting" and entry["level"] == alerting.YELLOW
    assert sent == []


def test_simulated_1_to_50_failures_then_success_sends_nothing(sent):
    """驗收：單次或連續失敗（不論幾次）本身都不發；恢復也不發（只進日報「已恢復」）。"""
    t = T0
    for i in range(50):
        t = T0 + timedelta(minutes=10 * i)
        alerting.collector_failed("youbike", "timeout", interval_minutes=10, now=t)
    t += timedelta(minutes=10)
    alerting.collector_succeeded("youbike", now=t)
    assert sent == []
    snap = alerting.snapshot(now=t + timedelta(minutes=1))
    assert snap["active"] == [] and snap["resolved"][0]["name"] == "youbike"


def test_transient_errors_below_threshold_send_nothing(sent):
    fail_until("bus", 2, T0, 2)
    alerting.collector_succeeded("bus", now=T0 + timedelta(minutes=5))
    assert sent == []
    assert alerting.load_state()["entries"] == {}
    # 但仍計入當日小錯誤（隔天日報看得到）
    snap = alerting.snapshot(now=T0 + timedelta(days=1))
    assert snap["errors_yesterday"] == {"bus": 2}
    assert snap["error_total_yesterday"] == 2


def test_failing_collector_is_yellow_in_daily_snapshot(sent):
    t = fail_until("parking", 15, T0, 4)
    snap = alerting.snapshot(now=t + timedelta(hours=1))
    assert [a["name"] for a in snap["active"]] == ["parking"]
    assert snap["active"][0]["level"] == alerting.YELLOW
    assert sent == []


# ── 每日類／放寬門檻（只影響日報 🟡） ─────────────────────

def test_daily_collector_alerts_at_n2_without_time_condition(sent):
    alerting.collector_failed("weather_daily", "x", interval_minutes=1440, now=T0)
    assert alerting.load_state()["entries"]["collector:weather_daily"]["state"] == "failing"
    alerting.collector_failed("weather_daily", "x", interval_minutes=1440, now=T0 + timedelta(minutes=1))
    assert alerting.load_state()["entries"]["collector:weather_daily"]["state"] == "alerting"


def test_threshold_for_rules(sent):
    assert alerting.threshold_for("a", 1) == (3, 15)
    assert alerting.threshold_for("a", 359) == (3, 15)
    assert alerting.threshold_for("a", 360) == (2, 0)
    assert alerting.threshold_for("news_events", 10) == (6, 60)


def test_flaky_upstream_override_is_wider(sent):
    fail_until("news_events", 10, T0, 5)   # 5 次、40 分：預設規則早就進 🟡，放寬後還沒
    assert alerting.load_state()["entries"]["collector:news_events"]["state"] == "failing"
    fail_until("news_events", 10, T0 + timedelta(minutes=50), 2)  # 第 7 次、60 分
    assert alerting.load_state()["entries"]["collector:news_events"]["state"] == "alerting"


# ── 收集失敗與 DB 寫入共用一個 key ──────────────────────

def test_db_and_collect_reasons_share_one_key(sent):
    for i in range(3):
        t = T0 + timedelta(minutes=10 * i)
        alerting.collector_failed("youbike", "DB 寫入失敗", reason="db", interval_minutes=10, now=t)
        # 收集本身成功（base.run 走成功路徑）不能把 DB 的失敗清掉
        alerting.collector_succeeded("youbike", now=t)
    assert alerting.load_state()["entries"]["collector:youbike"]["state"] == "alerting"
    alerting.collector_succeeded("youbike", reason="db", now=T0 + timedelta(minutes=40))
    assert "collector:youbike" not in alerting.load_state()["entries"]
    assert sent == []


# ── 舊版狀態檔（v1）升級 ────────────────────────────────

def test_v1_state_drops_pending_and_downgrades_collector_red(sent, _isolate_alert_state):
    _isolate_alert_state.write_text(json.dumps({
        "entries": {"collector:bus": {"state": "alerting", "level": "red", "notified_red": True,
                                      "name": "bus", "reasons": {"collect": {"count": 9}},
                                      "first_seen": T0.isoformat()},
                    "backup": {"state": "alerting", "level": "red", "notified_red": True,
                               "first_seen": T0.isoformat()}},
        "pending": [{"kind": "start", "key": "collector:bus", "at": T0.isoformat()}],
        "burst": {"members": ["collector:bus"]}, "daily": {},
    }), encoding="utf-8")
    state = alerting.load_state()
    assert state["version"] == 3 and "pending" not in state and "burst" not in state
    assert state["entries"]["collector:bus"]["level"] == alerting.YELLOW
    assert state["entries"]["backup"]["level"] == alerting.RED  # 非收集器告警不動
    alerting.collector_succeeded("bus", now=T0 + timedelta(hours=1))
    assert sent == []


def test_v2_state_drops_old_staleness_db_alert(sent, _isolate_alert_state):
    _isolate_alert_state.write_text(json.dumps({
        "version": 2, "daily": {},
        "entries": {"staleness_db": {"state": "alerting", "level": "red", "notified_red": True},
                    "backup": {"state": "alerting", "level": "red", "notified_red": True}},
    }), encoding="utf-8")
    state = alerting.load_state()
    assert state["version"] == 3 and list(state["entries"]) == ["backup"]


# ── 非 collector：raise／clear／event ─────────────────

def test_generic_red_sends_immediately_once_and_recovers(sent):
    assert alerting.raise_alert("backup", alerting.RED, "Supabase 每日備份失敗", now=T0) == "alerting"
    alerting.raise_alert("backup", alerting.RED, "Supabase 每日備份失敗", now=T0 + timedelta(hours=1))
    assert len(sent) == 1 and sent[0].startswith("🔴")
    alerting.clear_alert("backup", "Supabase 每日備份", now=T0 + timedelta(hours=3))
    assert len(sent) == 2 and sent[1].startswith("✅") and "3 小時" in sent[1]


def test_generic_yellow_silent_then_escalation_sends(sent):
    alerting.raise_alert("disk", alerting.YELLOW, "本機磁碟警告", now=T0)
    assert sent == []
    alerting.raise_alert("disk", alerting.RED, "本機磁碟嚴重", now=T0 + timedelta(minutes=30))
    assert len(sent) == 1
    alerting.clear_alert("disk", "本機磁碟", now=T0 + timedelta(hours=2))
    assert len(sent) == 2


def test_yellow_clear_sends_nothing(sent):
    alerting.raise_alert("pla_tracks_plate", alerting.YELLOW, "版型不認得", now=T0)
    alerting.clear_alert("pla_tracks_plate", now=T0 + timedelta(days=1))
    assert sent == []


def test_event_red_sends_yellow_only_recorded(sent):
    alerting.event("watchdog", alerting.YELLOW, "Watchdog 重啟進程", now=T0)
    assert sent == []
    alerting.event("lightning_upstream", alerting.RED, "台電落雷恢復", now=T0)
    assert len(sent) == 1
    assert len(alerting.recent_events("watchdog", T0 - timedelta(minutes=1))) == 1


# ── 季節性／事件驅動：沒資料不是錯誤 ────────────────────

class _EmptyCollector(BaseCollector):
    name = "env_jp_wbgt"
    interval_minutes = 60

    def __init__(self, result):
        self.storage = MagicMock()
        self.storage.save.return_value = "/tmp/fake.json"
        self.supabase_writer = None
        self.last_run = self.last_success_at = None
        self.run_count = self.error_count = self.consecutive_errors = 0
        self._result = result

    def collect(self):
        return self._result


@pytest.mark.parametrize("result", [
    {"no_change": True, "off_season": True},   # WBGT 季外
    {"data": [], "total": 0},                   # 颱風季外／無震／無雷
])
def test_seasonal_or_event_driven_empty_result_never_alerts(sent, result):
    c = _EmptyCollector(result)
    for _ in range(50):
        c.run()
    assert sent == []
    assert alerting.load_state()["entries"] == {}


# ── 狀態檔 ─────────────────────────────────────────────

def test_state_written_atomically(sent, _isolate_alert_state):
    alerting.collector_failed("bus", "x", interval_minutes=2, now=T0)
    path = _isolate_alert_state
    data = json.loads(path.read_text(encoding="utf-8"))
    assert "collector:bus" in data["entries"]
    assert [p.name for p in path.parent.iterdir()] == ["alert_state.json"]


def test_daily_buckets_pruned_to_three_days(sent):
    for d in range(6):
        alerting.collector_failed("bus", "x", interval_minutes=2, now=T0 + timedelta(days=d))
    assert len(alerting.load_state()["daily"]) == 3


# ── 送出失敗要重送（review F048）、_ACTIVITY 取鎖（F053）──────────

def test_generic_red_send_failure_retries_next_round(monkeypatch):
    out, ok = [], {"v": False}
    monkeypatch.setattr(alerting, "_sender", lambda text: out.append(text) or ok["v"])
    alerting.raise_alert("backup", alerting.RED, "備份失敗", now=T0)
    assert len(out) == 1
    assert alerting.load_state()["entries"]["backup"]["notified_red"] is False
    ok["v"] = True
    alerting.raise_alert("backup", alerting.RED, "備份失敗", now=T0 + timedelta(minutes=10))
    assert len(out) == 2 and out[1].startswith("🔴 備份失敗")
    alerting.raise_alert("backup", alerting.RED, "備份失敗", now=T0 + timedelta(minutes=20))
    assert len(out) == 2  # 送成功後不再重送


def test_still_down_send_failure_retries(monkeypatch, sent):
    alerting.raise_alert("backup", alerting.RED, "備份失敗", now=T0)
    monkeypatch.setattr(alerting, "_sender", lambda text: sent.append(text) and False)
    alerting.raise_alert("backup", alerting.RED, "備份失敗", now=T0 + timedelta(hours=25))
    assert alerting.load_state()["entries"]["backup"]["still_down_sent"] is False
    monkeypatch.setattr(alerting, "_sender", lambda text: sent.append(text) or True)
    alerting.raise_alert("backup", alerting.RED, "備份失敗", now=T0 + timedelta(hours=26))
    alerting.raise_alert("backup", alerting.RED, "備份失敗", now=T0 + timedelta(hours=27))
    assert [m[:1] for m in sent] == ["🔴", "⏳", "⏳"]


def test_stale_red_send_failure_retries_next_round(monkeypatch):
    out, ok = [], {"v": False}
    monkeypatch.setattr(alerting, "_sender", lambda text: out.append(text) or ok["v"])
    f = {"name": "bus", "stale": True, "basis": "write", "threshold_min": 30,
         "last_at": T0 - timedelta(hours=1)}
    alerting.update_staleness([f], now=T0)
    assert alerting.load_state()["entries"]["stale:bus"]["notified_red"] is False
    ok["v"] = True
    alerting.update_staleness([f], now=T0 + timedelta(minutes=15))
    assert len(out) == 2 and out[1].startswith("🔴 收集器疑似壞掉：bus")
    alerting.update_staleness([f], now=T0 + timedelta(minutes=30))
    assert len(out) == 2


def test_mark_activity_holds_lock(monkeypatch):
    class SpyLock:
        held = 0

        def __enter__(self):
            SpyLock.held += 1

        def __exit__(self, *a):
            return False
    monkeypatch.setattr(alerting, "_LOCK", SpyLock())
    monkeypatch.setattr(alerting, "_ACTIVITY", {})
    alerting.mark_success("bus", now=T0)
    alerting.mark_write("bus", 3, now=T0)
    assert SpyLock.held == 2


def test_unconfigured_telegram_is_not_retried(monkeypatch):
    """沒設 Telegram（VM 子行程）不算送失敗，不每輪退旗標重試。"""
    monkeypatch.setattr(alerting, "_sender", None)
    monkeypatch.setattr(config, "TELEGRAM_BOT_TOKEN", "", raising=False)
    monkeypatch.setattr(config, "TELEGRAM_CHAT_ID", "", raising=False)
    alerting.raise_alert("backup", alerting.RED, "備份失敗", now=T0)
    assert alerting.load_state()["entries"]["backup"]["notified_red"] is True


def test_deferred_first_red_restarts_still_down_clock(sent):
    """quiet（known_issue）期間建檔、之後才補送的 🔴：⏳ 從 🔴 實際送出起算，不是從建檔起算（Codex review PR #319）。"""
    f = {"name": "bus", "stale": True, "basis": "write", "threshold_min": 30, "last_at": T0 - timedelta(hours=1)}
    alerting.update_staleness([{**f, "quiet": True}], now=T0)
    t_red = T0 + timedelta(hours=30)  # quiet 解除，超過 24h 後才補送 🔴
    alerting.update_staleness([f], now=t_red)
    assert [m[:1] for m in sent] == ["🔴"]
    alerting.update_staleness([f], now=t_red + timedelta(minutes=15))
    assert [m[:1] for m in sent] == ["🔴"]  # 不可立刻補一則 ⏳
    alerting.update_staleness([f], now=t_red + timedelta(hours=25))
    assert [m[:1] for m in sent] == ["🔴", "⏳"]


def test_escalation_to_red_restarts_still_down_clock(sent):
    alerting.raise_alert("backup", alerting.YELLOW, "備份慢", now=T0)
    t_red = T0 + timedelta(hours=30)
    alerting.raise_alert("backup", alerting.RED, "備份失敗", now=t_red)
    alerting.raise_alert("backup", alerting.RED, "備份失敗", now=t_red + timedelta(minutes=15))
    assert [m[:1] for m in sent] == ["🔴"]

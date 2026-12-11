"""VM health_report 的記憶體指標與告警（2026-12-11）：MemAvailable／swap／PSI 讀取、門檻、讀不到時的處理、日報那行。"""
import importlib.util
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture(scope="module")
def health():
    spec = importlib.util.spec_from_file_location("health_report_mem_test", ROOT / "external/_shared/health_report.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


MEMINFO = """MemTotal:         942000 kB
MemFree:           41000 kB
MemAvailable:     358400 kB
SwapTotal:       2097152 kB
SwapFree:        1572864 kB
"""
PSI = """some avg10=0.50 avg60=0.40 avg300=0.30 total=123456
full avg10=1.00 avg60=2.00 avg300=12.34 total=654321
"""


def test_read_memory_metrics_parses_all_three(health, tmp_path):
    m, p = tmp_path / "meminfo", tmp_path / "psi"
    m.write_text(MEMINFO)
    p.write_text(PSI)
    out = health.read_memory_metrics(str(m), str(p))
    assert out == {"mem_available_mb": 350, "swap_used_mb": 512, "psi_mem_full_avg300": 12.34}


def test_unreadable_sources_are_none_not_zero(health, tmp_path):
    out = health.read_memory_metrics(str(tmp_path / "no_meminfo"), str(tmp_path / "no_psi"))
    assert out == {"mem_available_mb": None, "swap_used_mb": None, "psi_mem_full_avg300": None}
    # meminfo 在、PSI 不存在（核心沒開 PSI）：只有 PSI 是 None
    m = tmp_path / "meminfo"
    m.write_text(MEMINFO)
    out = health.read_memory_metrics(str(m), str(tmp_path / "no_psi"))
    assert out["mem_available_mb"] == 350 and out["psi_mem_full_avg300"] is None
    # 壞掉的內容也不是 0
    m.write_text("MemAvailable: abc kB\n")
    assert health.read_memory_metrics(str(m), str(tmp_path / "no_psi"))["mem_available_mb"] is None


def test_system_metrics_includes_memory_keys(health):
    out = health.system_metrics()
    assert {"mem_available_mb", "swap_used_mb", "psi_mem_full_avg300"} <= set(out)


@pytest.mark.parametrize("avail,expect_alert,expect_warn", [
    (149, True, False),    # < 150 紅
    (150, False, True),    # 邊界：150 不是紅，但 < 250 是黃
    (249, False, True),
    (250, False, False),
    (4000, False, False),
])
def test_mem_available_thresholds(health, avail, expect_alert, expect_warn):
    detail, alerts, warnings = health.memory_checks(
        {"mem_available_mb": avail, "swap_used_mb": 0, "psi_mem_full_avg300": 0.0})
    assert bool(alerts) is expect_alert and bool(warnings) is expect_warn
    assert detail["mem_available_mb"] == avail


def test_swap_and_psi_warnings(health):
    _, alerts, warnings = health.memory_checks({"mem_available_mb": 400, "swap_used_mb": 1025, "psi_mem_full_avg300": 10.5})
    assert alerts == [] and len(warnings) == 2
    assert any("swap" in w for w in warnings) and any("PSI" in w for w in warnings)
    _, alerts, warnings = health.memory_checks({"mem_available_mb": 400, "swap_used_mb": 1024, "psi_mem_full_avg300": 10})
    assert alerts == [] and warnings == []  # 門檻是「超過」才告警


def test_unknown_memory_is_not_treated_as_healthy(health):
    detail, alerts, warnings = health.memory_checks(
        {"mem_available_mb": None, "swap_used_mb": None, "psi_mem_full_avg300": None})
    assert alerts == []
    assert len(warnings) == 1 and "MemAvailable" in warnings[0]
    assert detail["mem_available_mb"] is None and detail["swap_used_mb"] is None and detail["psi_mem_full_avg300"] is None
    # PSI 單獨讀不到（核心未開）不告警
    _, alerts, warnings = health.memory_checks({"mem_available_mb": 400, "swap_used_mb": 0, "psi_mem_full_avg300": None})
    assert alerts == [] and warnings == []


def test_snapshot_carries_memory_alert_into_alerts(health, monkeypatch):
    monkeypatch.setattr(health, "load_targets", lambda: [])
    monkeypatch.setattr(health, "egress_ip", lambda: "1.2.3.4")
    monkeypatch.setattr(health, "system_metrics", lambda: {
        "hostname": "vm", "uptime_days": 1.0, "load_avg_1m": 0.1, "disk_used_pct": 10, "disk_avail": "9G",
        "mem_available_mb": 100, "swap_used_mb": 2048, "psi_mem_full_avg300": 11.0})
    snap = health.build_snapshot()
    assert any("可用記憶體 100 MB" in a for a in snap["alerts"])
    assert any("swap" in w for w in snap["warnings"]) and any("PSI" in w for w in snap["warnings"])
    assert snap["checks"]["memory"]["mem_available_mb"] == 100
    assert snap["system"]["mem_available_mb"] == 100


def _render(monkeypatch, system):
    from tasks import monitoring
    from tasks.daily_report import DailyReportTask

    snap = {"system": system, "egress_ip": "1.2.3.4", "collectors": {}, "outbound_health": {}, "alerts": []}
    monkeypatch.setattr(monitoring, "list_vm_health_snapshots", lambda **_: [
        {"host": "vm1", "is_lost": False, "snapshot": snap, "age_hours": 1}])
    return DailyReportTask([])._section_external_vm_health()


def test_daily_report_line_shows_mem_avail(monkeypatch):
    text = _render(monkeypatch, {"uptime_days": 3.5, "load_avg_1m": 0.2, "disk_used_pct": 40, "mem_available_mb": 312})
    assert "up 3.5d / load 0.2 / mem avail 312 MB / disk 40%" in text


def test_daily_report_line_old_snapshot_shows_na_not_zero(monkeypatch):
    text = _render(monkeypatch, {"uptime_days": 3.5, "load_avg_1m": 0.2, "disk_used_pct": 40})
    assert "mem avail n/a" in text and "mem avail 0" not in text

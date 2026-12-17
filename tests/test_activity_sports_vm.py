"""external/activity_sports_vm：腳本語法、cron 區塊、週報包裝只在頻道與 token 都有值時才發 Slack、健康報告登記。

程式本體在 taipei-gis-analytics，這裡只驗本 repo 的包裝與排程。
"""
import importlib.util
import os
import shutil
import subprocess
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
APP = ROOT / "external" / "activity_sports_vm"
SCRIPTS = ["deploy.sh", "pack_seed.sh", "setup_vm.sh", "setup_cron.sh", "run_activity_sports.sh", "push_slack_token.sh"]


@pytest.mark.parametrize("name", SCRIPTS)
def test_scripts_parse(name):
    subprocess.run(["bash", "-n", str(APP / name)], check=True)


def test_cron_block_only_adds_own_lines():
    text = (APP / "setup_cron.sh").read_text(encoding="utf-8")
    block = text.split("<<'CRON'\n", 1)[1].split("\nCRON\n", 1)[0]
    jobs = [ln for ln in block.splitlines() if ln and not ln.startswith("#")]
    assert jobs == [
        "13 5 * * * /opt/activity-sports/run_activity_sports.sh daily",
        "0 9 * * 1 /opt/activity-sports/run_activity_sports.sh weekly",
    ]
    assert not any(ln.startswith(("SHELL=", "PATH=")) for ln in block.splitlines())


def test_env_example_has_no_values():
    for ln in (APP / ".env.example").read_text(encoding="utf-8").splitlines():
        if ln and not ln.startswith("#"):
            key, _, value = ln.partition("=")
            assert value == "", f"{key} 範本不可帶值"


NEEDS = ["/usr/bin/flock", "/usr/bin/python3", "/usr/bin/nice", "/usr/bin/ionice", "/usr/bin/timeout"]


@pytest.mark.skipif(not all(os.path.exists(p) for p in NEEDS), reason="需要 Linux 的 flock／timeout")
@pytest.mark.parametrize("channel,token,expect_send", [
    ("", "", False),
    ("activity-test", "", False),
    ("", "xoxb-fake", False),
    ("activity-test", "xoxb-fake", True),
])
def test_weekly_sends_only_with_channel_and_token(tmp_path, channel, token, expect_send):
    app = tmp_path / "app"
    fake = app / "pipelines" / "activity" / "notify_pending_slack.py"
    fake.parent.mkdir(parents=True)
    (app / "backup_gazetteer.py").write_text("print('[INFO] backup: ok fake')\n", encoding="utf-8")
    fake.write_text(
        "import os, sys\n"
        "print('ARGS', ' '.join(sys.argv[1:]))\n"
        "print('CHANNEL', os.environ.get('SLACK_CHANNEL_DAILY', '<unset>'))\n",
        encoding="utf-8")
    # 環境檔裡就算有日報頻道，也不能被繼承
    (app / ".env").write_text(
        f"SLACK_CHANNEL_DAILY=pulse-日報\nACTIVITY_SLACK_CHANNEL={channel}\nSLACK_BOT_TOKEN={token}\n",
        encoding="utf-8")
    env = {"PATH": os.environ.get("PATH", "/usr/bin:/bin"),
           "ACTIVITY_VM_APP_DIR": str(app), "ACTIVITY_VM_VAR_DIR": str(tmp_path / "var"),
           "ACTIVITY_VM_LOG_DIR": str(tmp_path / "log"), "ACTIVITY_VM_MEM_MODE": "off"}
    r = subprocess.run(["bash", str(APP / "run_activity_sports.sh"), "weekly"], env=env)
    assert r.returncode == 0
    log = (tmp_path / "log" / "weekly.log").read_text(encoding="utf-8")
    args_line = next(ln for ln in log.splitlines() if ln.startswith("ARGS"))
    channel_line = next(ln for ln in log.splitlines() if ln.startswith("CHANNEL"))
    assert ("--send" in args_line) is expect_send
    assert ("--mark-notified" in args_line) is expect_send
    assert channel_line == ("CHANNEL activity-test" if expect_send else "CHANNEL <unset>")
    assert "[INFO] backup: ok" in log  # weekly 先備份字典


@pytest.mark.skipif(not all(os.path.exists(p) for p in NEEDS), reason="需要 Linux 的 flock／timeout")
def test_conf_file_overrides_env_channel(tmp_path):
    app = tmp_path / "app"
    fake = app / "pipelines" / "activity" / "notify_pending_slack.py"
    fake.parent.mkdir(parents=True)
    fake.write_text("import os\nprint('CHANNEL', os.environ.get('SLACK_CHANNEL_DAILY', '<unset>'))\n", encoding="utf-8")
    (app / "backup_gazetteer.py").write_text("print('[INFO] backup: ok fake')\n", encoding="utf-8")
    (app / ".env").write_text("SLACK_BOT_TOKEN=xoxb-fake\nACTIVITY_SLACK_CHANNEL=\n", encoding="utf-8")
    (app / "activity.conf").write_text("ACTIVITY_SLACK_CHANNEL=C0TEST\n", encoding="utf-8")
    env = {"PATH": os.environ.get("PATH", "/usr/bin:/bin"),
           "ACTIVITY_VM_APP_DIR": str(app), "ACTIVITY_VM_VAR_DIR": str(tmp_path / "var"),
           "ACTIVITY_VM_LOG_DIR": str(tmp_path / "log"), "ACTIVITY_VM_MEM_MODE": "off"}
    assert subprocess.run(["bash", str(APP / "run_activity_sports.sh"), "weekly"], env=env).returncode == 0
    assert "CHANNEL C0TEST" in (tmp_path / "log" / "weekly.log").read_text(encoding="utf-8")


def test_bad_mode_rejected():
    if shutil.which("bash") is None:
        pytest.skip("no bash")
    r = subprocess.run(["bash", str(APP / "run_activity_sports.sh"), "nope"], capture_output=True)
    assert r.returncode == 2


# ── 健康報告登記（external/_shared/health_report.py）──────────────────────
TZ = timezone(timedelta(hours=8))
NOW = datetime(2026, 12, 20, 7, 0, 0, tzinfo=TZ)


@pytest.fixture(scope="module")
def health():
    spec = importlib.util.spec_from_file_location("health_report_activity_test", ROOT / "external/_shared/health_report.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _check(health, name, log_text, tmp_path):
    t = next(x for x in health.DEFAULT_TARGETS if x["name"] == name)
    log = tmp_path / "x.log"
    log.write_text(log_text, encoding="utf-8")
    c = health.analyze_log(str(log), t["success_pattern"], t.get("run_pattern"), now=NOW,
                           window_h=t.get("window_h", 24), warn_pattern=t.get("warn_pattern"))
    return c, health.freshness_alerts([t], {name: c}, now=NOW), health.warn_line_warnings({name: c})


def test_health_patterns_match_wrapper_text():
    src = (APP / "run_activity_sports.sh").read_text(encoding="utf-8")
    for s in ("[INFO] $name: ok", "[ERROR] $name: FAILED", "[WARNING] 記憶體不足", "[WARNING] $MODE：上一輪還在跑"):
        assert s in src


def test_daily_ok_today_is_green(health, tmp_path):
    c, alerts, warns = _check(health, "activity_sports_daily",
                              "2026-12-20 05:15:10 [INFO] daily: ok（131 秒）\n", tmp_path)
    assert c["success_24h"] == 1 and not alerts and not warns


def test_daily_skipped_today_warns_but_not_red(health, tmp_path):
    text = ("2026-12-19 05:15:10 [INFO] daily: ok（131 秒）\n"
            "2026-12-20 05:13:01 [WARNING] 記憶體不足（MemAvailable 230 MB < 250 MB），跳過本輪\n")
    _, alerts, warns = _check(health, "activity_sports_daily", text, tmp_path)
    assert not alerts and warns and "記憶體不足" in warns[0]


def test_daily_failed_today_warns(health, tmp_path):
    text = ("2026-12-19 05:15:10 [INFO] daily: ok（131 秒）\n"
            "2026-12-20 05:16:01 [ERROR] daily: FAILED rc=1（170 秒）\n")
    _, alerts, warns = _check(health, "activity_sports_daily", text, tmp_path)
    assert not alerts and warns and "FAILED" in warns[0]


def test_daily_two_days_without_ok_is_red(health, tmp_path):
    text = ("2026-12-17 05:15:10 [INFO] daily: ok（131 秒）\n"
            "2026-12-18 05:16:01 [ERROR] daily: FAILED rc=1（170 秒）\n"
            "2026-12-19 05:13:01 [WARNING] 記憶體不足（MemAvailable 230 MB < 250 MB），跳過本輪\n"
            "2026-12-20 05:16:01 [ERROR] daily: FAILED rc=1（170 秒）\n")
    _, alerts, _ = _check(health, "activity_sports_daily", text, tmp_path)
    assert alerts and "activity_sports_daily" in alerts[0]


def test_backup_weekly_freshness(health, tmp_path):
    _, alerts, _ = _check(health, "activity_sports_gazetteer_backup",
                          "2026-12-14 09:00:05 [INFO] backup: ok（3 秒）\n", tmp_path)
    assert not alerts
    _, alerts, _ = _check(health, "activity_sports_gazetteer_backup",
                          "2026-12-07 09:00:05 [INFO] backup: ok（3 秒）\n", tmp_path)
    assert alerts

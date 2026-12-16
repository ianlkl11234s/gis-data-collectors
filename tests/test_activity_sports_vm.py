"""external/activity_sports_vm：腳本語法、cron 區塊、週報包裝只在頻道與 token 都有值時才發 Slack。

程式本體在 taipei-gis-analytics，這裡只驗本 repo 的包裝與排程。
"""
import os
import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
APP = ROOT / "external" / "activity_sports_vm"
SCRIPTS = ["deploy.sh", "pack_seed.sh", "setup_vm.sh", "setup_cron.sh", "run_activity_sports.sh"]


@pytest.mark.parametrize("name", SCRIPTS)
def test_scripts_parse(name):
    subprocess.run(["bash", "-n", str(APP / name)], check=True)


def test_cron_block_only_adds_own_lines():
    text = (APP / "setup_cron.sh").read_text(encoding="utf-8")
    block = text.split("<<'CRON'\n", 1)[1].split("\nCRON\n", 1)[0]
    jobs = [ln for ln in block.splitlines() if ln and not ln.startswith("#")]
    assert jobs == [
        "30 6 * * * /opt/activity-sports/run_activity_sports.sh daily",
        "0 9 * * 1 /opt/activity-sports/run_activity_sports.sh weekly",
    ]
    assert not any(ln.startswith(("SHELL=", "PATH=")) for ln in block.splitlines())


def test_env_example_has_no_values():
    for ln in (APP / ".env.example").read_text(encoding="utf-8").splitlines():
        if ln and not ln.startswith("#"):
            key, _, value = ln.partition("=")
            assert value == "", f"{key} 範本不可帶值"


NEEDS = ["/usr/bin/flock", "/usr/bin/python3", "/usr/bin/nice", "/usr/bin/timeout"]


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


def test_bad_mode_rejected():
    if shutil.which("bash") is None:
        pytest.skip("no bash")
    r = subprocess.run(["bash", str(APP / "run_activity_sports.sh"), "nope"], capture_output=True)
    assert r.returncode == 2

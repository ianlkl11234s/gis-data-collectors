"""external/taipower_vm：VM runner 的到期判斷、state、import closure 與 cron 守門。

runner 主體沿用 moa_opendata_vm（lock／buffer flush／fail-closed 那幾條在 test_moa_opendata_vm.py 已驗），
這裡只驗台電版不同的地方：3 支 collector、5 分鐘 cron 下的到期判斷、打包清單、cron 分鐘與 timeout。
"""
import json
import os
import re
import subprocess
import sys
from datetime import datetime, timedelta
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
VM_DIR = ROOT / "external" / "taipower_vm"
sys.path.insert(0, str(VM_DIR))

import taipower_run as runner  # noqa: E402

NOW = datetime(2026, 11, 30, 12, 1, tzinfo=runner.TAIPEI_TZ)
INTERVALS = {"power_taipower": 10, "nuclear_radiation": 15, "lightning_events": 30}


def test_collectors_are_the_three_taipower_ones():
    assert list(runner.COLLECTORS) == ["power_taipower", "nuclear_radiation", "lightning_events"]


def test_five_minute_cron_hits_each_interval(monkeypatch):
    """cron 每 5 分跑一次 --all-due：上一輪成功後，剛好在 interval 那一輪才到期（不會晚一輪）。"""
    monkeypatch.setattr(runner, "interval_of", lambda name: INTERVALS[name])
    for name, minutes in INTERVALS.items():
        last = (NOW - timedelta(minutes=minutes, seconds=-20)).isoformat()  # 上一輪晚 20 秒才寫 state
        assert runner.plan([], True, NOW, {name: last}).count(name) == 1
        early = (NOW - timedelta(minutes=minutes - 5)).isoformat()
        state = {n: NOW.isoformat() for n in INTERVALS}
        state[name] = early
        assert name not in runner.plan([], True, NOW, state)


def test_state_dir_sits_outside_data_dir(monkeypatch):
    monkeypatch.delenv("TAIPOWER_STATE_DIR", raising=False)
    monkeypatch.setenv("DATA_DIR", "/var/lib/taipower/data")
    assert runner.state_dir() == Path("/var/lib/taipower/state")


def test_run_collectors_records_only_successes(tmp_path, monkeypatch):
    monkeypatch.delenv("DATA_DIR", raising=False)
    state_path = tmp_path / "state" / "last_success.json"
    rc = runner.run_collectors(
        ["power_taipower", "nuclear_radiation"], state_path,
        runner=lambda args: runner.EXIT_FAILED if args[-1] == "power_taipower" else runner.EXIT_OK,
    )
    assert rc == runner.EXIT_FAILED
    assert set(json.loads(state_path.read_text())) == {"nuclear_radiation"}


def test_registry_names_and_intervals_match_config():
    out = _run_in_subprocess(
        "import taipower_run as r; r.bootstrap_import_path();"
        "print(json.dumps({n: [r.load_collector_class(n).name, r.interval_of(n)] for n in r.COLLECTORS}))"
    )
    data = json.loads(out.strip().splitlines()[-1])
    assert data == {n: [n, INTERVALS[n]] for n in INTERVALS}


def test_import_closure_is_light_and_fully_packaged():
    """bootstrap 後的 import closure 不得拉進重量級套件，且每個 repo 模組都在 deploy.sh 清單內。"""
    out = _run_in_subprocess(
        "import taipower_run as r; r.bootstrap_import_path();"
        "[r.load_collector_class(n) for n in r.COLLECTORS];"
        "import tasks.archive, storage.supabase_writer;"
        "root = r.APP_DIR.resolve();"
        "files = sorted(str(Path(m.__file__).resolve().relative_to(root)) for m in list(sys.modules.values())"
        "  if getattr(m, '__file__', None) and Path(m.__file__).resolve().is_relative_to(root));"
        "heavy = [m for m in ('numpy', 'yaml', 'shapely', 'xarray', 'schedule', 'flask', 'scripts') if m in sys.modules];"
        "print(json.dumps({'files': files, 'heavy': heavy}))"
    )
    data = json.loads(out.strip().splitlines()[-1])
    assert data["heavy"] == []
    deploy = (VM_DIR / "deploy.sh").read_text()
    listed = set(re.search(r"REPO_FILES=\(\n(.*?)\n\)", deploy, re.S).group(1).split())
    loaded = {f for f in data["files"] if not f.startswith("external/")}
    assert "collectors/__init__.py" not in loaded and "tasks/__init__.py" not in loaded
    assert loaded <= listed, sorted(loaded - listed)
    for name in INTERVALS:
        assert f"collectors/{name}.py" in listed


def test_cron_block_minutes_and_timeouts():
    cron = (VM_DIR / "setup_cron.sh").read_text()
    assert "# ─── taipower cron BEGIN ───" in cron and "# ─── taipower cron END ───" in cron
    lines = [line for line in cron.splitlines() if re.match(r"^[0-9*]", line)]
    collect = next(line for line in lines if "--all-due" in line)
    archive = next(line for line in lines if "--archive" in line)
    assert collect.split()[0] == "1-59/5"
    minutes = range(1, 60, 5)
    for minute in minutes:  # ship */10（:00）、isohe x8、immigration :07、既有 :13／:27
        assert minute % 10 not in (0, 8) and minute not in (7, 13, 27)
    outer = int(re.search(r"timeout -k \d+ (\d+) ", collect).group(1))
    assert outer < 5 * 60
    assert archive.split()[:2] == ["29", "3"]


def test_archive_has_own_timeout_bounded_by_cron():
    """歸檔不共用收集的 120s（12-12～12-15 連 4 晚逾時）；收集上限不變，歸檔上限短於 cron 外層。"""
    assert runner.CHILD_TIMEOUT_SEC == 120
    assert runner.ARCHIVE_TIMEOUT_SEC == 600
    cron = (VM_DIR / "setup_cron.sh").read_text()
    archive = next(line for line in cron.splitlines() if re.match(r"^[0-9*]", line) and "--archive" in line)
    outer = int(re.search(r"timeout -k \d+ (\d+) ", archive).group(1))
    assert runner.ARCHIVE_TIMEOUT_SEC < outer


def test_spawn_uses_archive_timeout_only_for_archive(monkeypatch):
    seen = []

    def fake_run(cmd, timeout, check):
        seen.append((cmd[-1], timeout))
        return subprocess.CompletedProcess(cmd, 0)

    monkeypatch.setattr(runner.subprocess, "run", fake_run)
    runner.spawn(["--_child-run", "power_taipower"])
    runner.spawn(["--_child-archive"], timeout=runner.ARCHIVE_TIMEOUT_SEC)
    assert seen == [("power_taipower", runner.CHILD_TIMEOUT_SEC), ("--_child-archive", runner.ARCHIVE_TIMEOUT_SEC)]


def test_spawn_timeout_message_names_the_limit(monkeypatch, capsys):
    def boom(cmd, timeout, check):
        raise subprocess.TimeoutExpired(cmd, timeout)

    monkeypatch.setattr(runner.subprocess, "run", boom)
    assert runner.spawn(["--_child-archive"], timeout=600) == runner.EXIT_FAILED
    assert "超過 600s" in capsys.readouterr().out


def test_setup_vm_never_overwrites_env():
    setup = (VM_DIR / "setup_vm.sh").read_text()
    assert 'if [ ! -f "$APP_DIR/.env" ]' in setup
    assert "/opt/taipower" in setup and "moa" not in setup.lower()


def _run_in_subprocess(code: str) -> str:
    env = {k: v for k, v in os.environ.items()
           if not k.startswith(("SUPABASE", "S3_", "AWS_", "TELEGRAM"))}
    env["DATA_DIR"] = str(Path(os.environ.get("TMPDIR", "/tmp")) / "taipower_vm_test_data")
    env["SUPABASE_ENABLED"] = "false"
    # config.py 的 load_dotenv() 會往上找到主 checkout 的環境檔；子行程一律停用。
    proc = subprocess.run(
        [sys.executable, "-c", "import json, sys; from pathlib import Path;"
         "import dotenv; dotenv.load_dotenv = lambda *a, **k: False;"
         f"sys.path.insert(0, {str(VM_DIR)!r}); {code}"],
        cwd=str(VM_DIR), env=env, capture_output=True, text=True, timeout=120,
    )
    if proc.returncode != 0:
        pytest.fail(proc.stderr[-2000:])
    return proc.stdout

"""external/wra_vm：VM runner 的到期判斷、state、import closure 與 cron 守門。

runner 主體與 taipower_vm 相同（lock／buffer flush／fail-closed 在 test_moa_opendata_vm.py 已驗），
這裡驗水利署版不同的地方：5 支 collector、每日兩支不進 --all-due、10 分 cron、打包清單（含 bs4 依賴）。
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
VM_DIR = ROOT / "external" / "wra_vm"
sys.path.insert(0, str(VM_DIR))

import wra_run as runner  # noqa: E402

NOW = datetime(2026, 11, 30, 12, 1, tzinfo=runner.TAIPEI_TZ)
INTERVALS = {"river_water_level": 10, "groundwater_level": 60, "water_reservoir": 60,
             "water_reservoir_daily_ops": 1440, "wra_drought_alert": 1440}
DAILY = {"water_reservoir_daily_ops", "wra_drought_alert"}


def test_collectors_and_named_only():
    assert set(runner.COLLECTORS) == set(INTERVALS)
    assert runner.NAMED_ONLY == DAILY


def test_ten_minute_cron_hits_each_interval_and_skips_daily(monkeypatch):
    """cron 每 10 分跑 --all-due：上一輪成功後剛好在 interval 那一輪到期；每日兩支永遠不進 --all-due。"""
    monkeypatch.setattr(runner, "interval_of", lambda name: INTERVALS[name])
    assert set(runner.plan([], True, NOW, {})) == set(INTERVALS) - DAILY
    for name, minutes in INTERVALS.items():
        if name in DAILY:
            continue
        last = (NOW - timedelta(minutes=minutes, seconds=-30)).isoformat()  # 上一輪晚 30 秒才寫 state
        assert runner.plan([], True, NOW, {name: last}).count(name) == 1
        state = {n: NOW.isoformat() for n in INTERVALS}
        state[name] = (NOW - timedelta(minutes=minutes - 10)).isoformat()
        assert name not in runner.plan([], True, NOW, state)
    assert runner.plan(sorted(DAILY), False, NOW, {}) == sorted(DAILY)


def test_state_dir_sits_outside_data_dir(monkeypatch):
    monkeypatch.delenv("WRA_STATE_DIR", raising=False)
    monkeypatch.setenv("DATA_DIR", "/var/lib/wra/data")
    assert runner.state_dir() == Path("/var/lib/wra/state")


def test_run_collectors_records_only_successes(tmp_path, monkeypatch):
    monkeypatch.delenv("DATA_DIR", raising=False)
    state_path = tmp_path / "state" / "last_success.json"
    rc = runner.run_collectors(
        ["river_water_level", "groundwater_level"], state_path,
        runner=lambda args: runner.EXIT_FAILED if args[-1] == "river_water_level" else runner.EXIT_OK,
    )
    assert rc == runner.EXIT_FAILED
    assert set(json.loads(state_path.read_text())) == {"groundwater_level"}


def test_registry_names_and_intervals_match_config():
    out = _run_in_subprocess(
        "import wra_run as r; r.bootstrap_import_path();"
        "print(json.dumps({n: [r.load_collector_class(n).name, r.interval_of(n)] for n in r.COLLECTORS}))"
    )
    data = json.loads(out.strip().splitlines()[-1])
    assert data == {n: [n, INTERVALS[n]] for n in INTERVALS}


def test_import_closure_is_light_and_fully_packaged():
    """bootstrap 後的 import closure 不得拉進重量級套件，且每個 repo 模組都在 deploy.sh 清單內。"""
    out = _run_in_subprocess(
        "import wra_run as r; r.bootstrap_import_path();"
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
    assert "# ─── wra cron BEGIN ───" in cron and "# ─── wra cron END ───" in cron
    lines = [line for line in cron.splitlines() if re.match(r"^[0-9*]", line)]
    collect = next(line for line in lines if "--all-due" in line)
    daily = next(line for line in lines if "water_reservoir_daily_ops wra_drought_alert" in line)
    archive = next(line for line in lines if "--archive" in line)
    assert collect.split()[0] == "9-59/10"
    taipower = set(range(1, 60, 5))
    for minute in list(range(9, 60, 10)) + [43]:  # 奇數、非 x8、避開 :07／:13／:27 與 taipower
        assert minute % 2 == 1 and minute % 10 != 8 and minute not in (7, 13, 27) and minute not in taipower
    assert daily.split()[:2] == ["43", "10,16"]
    outer = int(re.search(r"timeout -k \d+ (\d+) ", collect).group(1))
    assert outer < 10 * 60
    assert archive.split()[:2] == ["37", "3"]


def test_setup_vm_never_overwrites_env():
    setup = (VM_DIR / "setup_vm.sh").read_text()
    assert 'if [ ! -f "$APP_DIR/.env" ]' in setup
    assert "/opt/wra" in setup and "moa" not in setup.lower() and "taipower" not in setup.lower()
    assert "bs4" in setup and "beautifulsoup4" in setup


def _run_in_subprocess(code: str) -> str:
    env = {k: v for k, v in os.environ.items()
           if not k.startswith(("SUPABASE", "S3_", "AWS_", "TELEGRAM"))}
    env["DATA_DIR"] = str(Path(os.environ.get("TMPDIR", "/tmp")) / "wra_vm_test_data")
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

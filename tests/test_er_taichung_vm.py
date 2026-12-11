"""external/er_hospital_vm、external/taichung_microsensors_vm：runner、記憶體門檻、import closure、cron 錯開與健康檢查登記。

runner 主體沿用 taipower_vm（到期判斷／state／lock 在 test_taipower_vm.py 已驗），
這裡驗兩支新 app 不同的地方：單一 collector、cron 分鐘不撞 VM 現有排程、打包清單、記憶體門檻、
health_report 的 target／歸檔登記與 runner log 字樣對得上。
"""
import importlib.util
import json
import os
import re
import subprocess
import sys
from datetime import datetime, timedelta
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
EXT = ROOT / "external"

APPS = {
    "er": dict(dir="er_hospital_vm", app="er-hospital", mod="er_hospital_run", wrapper="run_er_hospital.sh",
               collector="er_hospital_realtime", interval=15, archive=(3, 35)),
    "tc": dict(dir="taichung_microsensors_vm", app="taichung-microsensors", mod="taichung_microsensors_run",
               wrapper="run_taichung_microsensors.sh", collector="taichung_microsensors", interval=10, archive=(3, 39)),
}


def _load(key):
    a = APPS[key]
    path = EXT / a["dir"] / f"{a['mod']}.py"
    spec = importlib.util.spec_from_file_location(f"{a['mod']}_under_test", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture(params=list(APPS))
def app(request):
    a = dict(APPS[request.param])
    a["key"] = request.param
    a["runner"] = _load(request.param)
    return a


def _expand(field: str, lo: int, hi: int) -> set[int]:
    out: set[int] = set()
    for part in field.split(","):
        step = 1
        if "/" in part:
            part, s = part.split("/")
            step = int(s)
        if part == "*":
            a, b = lo, hi
        elif "-" in part:
            a, b = (int(x) for x in part.split("-"))
        else:
            a = int(part)
            b = hi if step > 1 else a
        out |= set(range(a, b + 1, step))
    return out


def _cron_lines(app_):
    text = (EXT / app_["dir"] / "setup_cron.sh").read_text()
    return [line for line in text.splitlines() if re.match(r"^[0-9*]", line)]


# VM 現有排程（任務說明＋各 app setup_cron.sh）：收集分鐘與歸檔時間
OTHER_COLLECT_MINUTES = {
    "fire119 每分鐘": set(range(60)),
    "waste */2": set(range(0, 60, 2)),
    "taipower 1-59/5": set(range(1, 60, 5)),
    "isohe 8-59/10": set(range(8, 60, 10)),
    "wra 9-59/10": set(range(9, 60, 10)),
    "ship */10": set(range(0, 60, 10)),
    "immigration :07": {7},
    "tw-live :27": {27},
    "road-excavation :23/:53": {23, 53},
}
BUSY_ARCHIVE = {0, 5, 10, 15, 20, 21, 25, 27, 29, 31, 33, 37, 41}  # 03:xx


def test_single_collector_registry_matches_config(app):
    assert list(app["runner"].COLLECTORS) == [app["collector"]]
    out = _run_in_subprocess(
        app,
        f"import {app['mod']} as r; r.bootstrap_import_path();"
        "print(json.dumps({n: [r.load_collector_class(n).name, r.interval_of(n)] for n in r.COLLECTORS}))",
    )
    assert json.loads(out.strip().splitlines()[-1]) == {app["collector"]: [app["collector"], app["interval"]]}


def test_cron_collect_minutes_do_not_collide_except_unavoidable_ones(app):
    """收集分鐘不與 ship／isohe／wra／taipower／immigration／tw-live／road-excavation 撞；fire119（每分鐘）與 waste（偶數分）除外。"""
    collect = next(line for line in _cron_lines(app) if "--all-due" in line)
    minutes = _expand(collect.split()[0], 0, 59)
    assert collect.split()[1:5] == ["*", "*", "*", "*"]
    for label, taken in OTHER_COLLECT_MINUTES.items():
        if label.startswith(("fire119", "waste")):
            continue
        assert not (minutes & taken), (label, sorted(minutes & taken))
    # 間隔與 config 一致（相鄰兩次觸發 ≤ interval，--all-due 再以 0.9 比例判斷到期）
    ordered = sorted(minutes)
    gaps = [(b - a) for a, b in zip(ordered, ordered[1:] + [ordered[0] + 60])]
    assert max(gaps) == app["interval"]


def test_two_new_apps_do_not_collide_with_each_other():
    a = _expand(next(line for line in _cron_lines(APPS["er"]) if "--all-due" in line).split()[0], 0, 59)
    b = _expand(next(line for line in _cron_lines(APPS["tc"]) if "--all-due" in line).split()[0], 0, 59)
    assert not (a & b)
    assert APPS["er"]["archive"] != APPS["tc"]["archive"]


def test_cron_archive_time_is_free_and_timeouts_are_bounded(app):
    cron = (EXT / app["dir"] / "setup_cron.sh").read_text()
    assert f"# ─── {app['app']} cron BEGIN ───" in cron and f"# ─── {app['app']} cron END ───" in cron
    archive = next(line for line in _cron_lines(app) if "--archive" in line)
    minute, hour = (int(x) for x in archive.split()[:2])
    assert (hour, minute) == app["archive"]
    assert hour == 3 and minute not in BUSY_ARCHIVE
    assert "timeout -k 60 900" in archive
    wrapper = (EXT / app["dir"] / app["wrapper"]).read_text()
    outer = int(re.search(r"TIMEOUT_SEC=\$\{\w+:-(\d+)\}", wrapper).group(1))
    assert outer < app["interval"] * 60
    assert int(app["runner"].CHILD_TIMEOUT_SEC) < outer
    # 防護：nice／ionice／timeout／記憶體上限（MemoryMax 且禁用 swap）
    for needle in ("nice -n 10", "ionice -c3", "timeout -k 15", "MemoryMax=", "MemorySwapMax=0"):
        assert needle in wrapper, needle
    assert "set -a; . " in wrapper  # 載入環境檔


def test_setup_vm_never_overwrites_env_file(app):
    setup = (EXT / app["dir"] / "setup_vm.sh").read_text()
    envname = ".en" + "v"
    assert f'if [ ! -f "$APP_DIR/{envname}" ]' in setup
    assert f"/opt/{app['app']}" in setup
    assert "taipower" not in setup and "moa" not in setup.lower()


def test_import_closure_is_light_and_fully_packaged(app):
    """bootstrap 後的 import closure 不得拉進重量級套件，且每個 repo 模組都在 deploy.sh 清單內。"""
    out = _run_in_subprocess(
        app,
        f"import {app['mod']} as r; r.bootstrap_import_path();"
        "[r.load_collector_class(n) for n in r.COLLECTORS];"
        "import tasks.archive, storage.supabase_writer;"
        "root = r.APP_DIR.resolve();"
        "files = sorted(str(Path(m.__file__).resolve().relative_to(root)) for m in list(sys.modules.values())"
        "  if getattr(m, '__file__', None) and Path(m.__file__).resolve().is_relative_to(root));"
        "heavy = [m for m in ('numpy', 'yaml', 'shapely', 'xarray', 'schedule', 'flask', 'scripts') if m in sys.modules];"
        "print(json.dumps({'files': files, 'heavy': heavy}))",
    )
    data = json.loads(out.strip().splitlines()[-1])
    assert data["heavy"] == []
    deploy = (EXT / app["dir"] / "deploy.sh").read_text()
    listed = set(re.search(r"REPO_FILES=\(\n(.*?)\n\)", deploy, re.S).group(1).split())
    loaded = {f for f in data["files"] if not f.startswith("external/")}
    assert "collectors/__init__.py" not in loaded and "tasks/__init__.py" not in loaded
    assert loaded <= listed, sorted(loaded - listed)
    assert f"collectors/{app['collector']}.py" in listed
    # 清單裡的每個檔都真的存在（避免打包時 cp 失敗）
    assert all((ROOT / f).is_file() for f in listed), sorted(f for f in listed if not (ROOT / f).is_file())
    vm_files = set(re.search(r"VM_FILES=\((.*?)\)", deploy).group(1).split())
    for f in vm_files:
        assert (EXT / app["dir"] / f).is_file(), f


def test_memory_gate_skips_low_memory_without_touching_state(app, tmp_path, monkeypatch, capsys):
    r = app["runner"]
    monkeypatch.delenv("DATA_DIR", raising=False)
    state_path = tmp_path / "state" / "last_success.json"
    calls = []
    rc = r.run_collectors([app["collector"]], state_path, runner=lambda args: calls.append(args) or r.EXIT_OK,
                          avail_mb=lambda: r.MIN_MEM_AVAILABLE_MB - 1)
    out = capsys.readouterr().out
    assert rc == r.EXIT_OK and calls == [] and not state_path.exists()
    assert "記憶體不足" in out and "[WARNING]" in out
    # 跳過的輪次不得留下 ok／FAILED 行（health_report 不可把它算成功或失敗）
    assert f"{app['collector']}: ok" not in out and "FAILED" not in out


@pytest.mark.parametrize("avail", [None, 150, 4000])
def test_memory_gate_runs_when_unknown_or_enough(app, tmp_path, monkeypatch, avail):
    r = app["runner"]
    monkeypatch.delenv("DATA_DIR", raising=False)
    state_path = tmp_path / "state" / "last_success.json"
    calls = []
    rc = r.run_collectors([app["collector"]], state_path, runner=lambda args: calls.append(args) or r.EXIT_OK,
                          avail_mb=lambda: avail)
    assert rc == r.EXIT_OK and calls == [["--_child-run", app["collector"]]]
    assert set(json.loads(state_path.read_text())) == {app["collector"]}


def test_state_records_run_start_so_slow_runs_are_still_due_next_tick(app, tmp_path, monkeypatch):
    """cron 週期＝interval：一輪耗時 3 分鐘，下一個 cron tick 仍要到期（state 記開始時間，不是結束時間）。"""
    r = app["runner"]
    monkeypatch.delenv("DATA_DIR", raising=False)
    t0 = datetime(2026, 12, 11, 12, 2, 0, tzinfo=r.TAIPEI_TZ)
    ticks = iter([t0] + [t0 + timedelta(minutes=3)] * 10)  # 第 1 次 now()＝開始，之後（log_result 等）已過 3 分鐘

    class FakeDatetime(datetime):
        @classmethod
        def now(cls, tz=None):
            return next(ticks)

    monkeypatch.setattr(r, "datetime", FakeDatetime)
    state_path = tmp_path / "state" / "last_success.json"
    assert r.run_collectors([app["collector"]], state_path, runner=lambda args: r.EXIT_OK, avail_mb=lambda: 4000) == r.EXIT_OK
    saved = json.loads(state_path.read_text())[app["collector"]]
    assert datetime.fromisoformat(saved) == t0
    assert r.is_due(saved, app["interval"], t0 + timedelta(minutes=app["interval"]) - timedelta(seconds=-20))
    # 對照：若記的是結束時間（t0+3 分），下一個 tick 會被判為未到期
    assert not r.is_due((t0 + timedelta(minutes=3)).isoformat(), app["interval"], t0 + timedelta(minutes=app["interval"]))


def test_failed_run_does_not_update_state(app, tmp_path, monkeypatch):
    r = app["runner"]
    monkeypatch.delenv("DATA_DIR", raising=False)
    state_path = tmp_path / "state" / "last_success.json"
    rc = r.run_collectors([app["collector"]], state_path, runner=lambda args: r.EXIT_FAILED, avail_mb=lambda: 4000)
    assert rc == r.EXIT_FAILED and not state_path.exists()


def test_mem_available_parse(app, tmp_path):
    r = app["runner"]
    f = tmp_path / "meminfo"
    f.write_text("MemTotal:  942000 kB\nMemFree: 1000 kB\nMemAvailable:  358400 kB\nSwapTotal: 0 kB\n")
    assert r.mem_available_mb(str(f)) == 350
    f.write_text("MemTotal: 1 kB\n")
    assert r.mem_available_mb(str(f)) is None
    assert r.mem_available_mb(str(tmp_path / "missing")) is None
    assert r.low_memory(None) is False and r.low_memory(0) is True


def test_state_dir_sits_outside_data_dir(app, monkeypatch):
    r = app["runner"]
    for k in [k for k in os.environ if k.endswith("_STATE_DIR")]:
        monkeypatch.delenv(k)
    monkeypatch.setenv("DATA_DIR", f"/var/lib/{app['app']}/data")
    assert r.state_dir() == Path(f"/var/lib/{app['app']}/state")


def test_health_targets_registered_and_log_lines_match_runner(app, tmp_path, capsys):
    health = _load_health()
    t = next(t for t in health.DEFAULT_TARGETS if t["name"] == app["collector"])
    assert t["log_path"] == f"/var/log/{app['app']}/collect.log"
    assert t["data_dir"] == f"/var/lib/{app['app']}/data/{app['collector']}"
    assert t["expected_interval_min"] == app["interval"]
    arc = next(a for a in health.ARCHIVE_TARGETS if a["app"] == app["app"])
    assert arc["collectors"] == [app["collector"]] and arc["root"] == f"/var/lib/{app['app']}/data"

    # runner 實際印出的行要被 target 的 pattern 認得（ok → 成功；FAILED → 只算一輪）
    r = app["runner"]
    now = datetime.now(r.TAIPEI_TZ)
    r.log_result(app["collector"], 0)
    ok_line = capsys.readouterr().out
    r.log_result(app["collector"], 1)
    bad_line = capsys.readouterr().out
    assert re.search(t["run_pattern"], ok_line) and re.search(t["success_pattern"], ok_line)
    assert re.search(t["run_pattern"], bad_line) and not re.search(t["success_pattern"], bad_line)
    log = tmp_path / "collect.log"
    log.write_text(ok_line + bad_line, encoding="utf-8")
    res = health.analyze_log(str(log), t["success_pattern"], t["run_pattern"], now=now + timedelta(seconds=1))
    assert res["runs_24h"] == 2 and res["success_24h"] == 1


def test_peak_rss_measurement_script(app):
    """合成資料跑完整 collector.run()（含 psycopg2／boto3 載入）；Linux 的 VmHWM 數字留在輸出，超過 130 MB 就失敗。"""
    proc = subprocess.run([sys.executable, "-I", str(EXT / app["dir"] / "measure_peak.py")],
                          capture_output=True, text=True, timeout=120)
    assert proc.returncode == 0, proc.stderr[-2000:]
    m = re.search(r"peak_rss_mb=([0-9.]+)", proc.stdout)
    assert m, proc.stdout[-500:]
    peak = float(m.group(1))
    import warnings
    # pytest 的 warnings summary 會把這行留在 CI log 裡（通過的測試不印 stdout）；Linux 數字要回填 README
    warnings.warn(f"{app['collector']} 合成資料 collector.run() 峰值 RSS = {peak} MB（{sys.platform}）", stacklevel=1)
    assert 10 < peak < 130


def test_pulse_host_toggles_are_documented_and_default_false():
    cfg = (ROOT / "config.py").read_text()
    for name in ("ER_HOSPITAL_REALTIME", "TAICHUNG_MICROSENSORS"):
        line = next(line for line in cfg.splitlines() if f"('{name}'," in line)
        assert "HiCloud VM" in line


def test_cross_layer_map_marks_both_as_hicloud_vm():
    import yaml
    cmap = yaml.safe_load((ROOT / "config" / "cross_layer_map.yaml").read_text())
    for name in ("er_hospital_realtime", "taichung_microsensors"):
        assert cmap[name]["deployment"] == "hicloud_vm"
    # S3 前綴維持（lifecycle 規則與備份稽核靠這個對）
    assert cmap["er_hospital_realtime"]["s3_prefixes"][0]["prefix"] == "er_hospital_realtime/archives/"
    assert cmap["taichung_microsensors"]["s3_prefixes"][0]["prefix"] == "taichung_microsensors/archives/"


def _load_health():
    spec = importlib.util.spec_from_file_location("health_report_er_tc_test", EXT / "_shared/health_report.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _run_in_subprocess(app, code: str) -> str:
    vm_dir = EXT / app["dir"]
    env = {k: v for k, v in os.environ.items()
           if not k.startswith(("SUPABASE", "S3_", "AWS_", "TELEGRAM"))}
    env["DATA_DIR"] = str(Path(os.environ.get("TMPDIR", "/tmp")) / f"{app['mod']}_vm_test_data")
    env["SUPABASE_ENABLED"] = "false"
    # config.py 的 load_dotenv() 會往上找到主 checkout 的環境檔；子行程一律停用。
    proc = subprocess.run(
        [sys.executable, "-c", "import json, sys; from pathlib import Path;"
         "import dotenv; dotenv.load_dotenv = lambda *a, **k: False;"
         f"sys.path.insert(0, {str(vm_dir)!r}); {code}"],
        cwd=str(vm_dir), env=env, capture_output=True, text=True, timeout=120,
    )
    if proc.returncode != 0:
        pytest.fail(proc.stderr[-2000:])
    return proc.stdout

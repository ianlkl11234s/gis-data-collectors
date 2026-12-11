"""external/_shared/setup_health.sh 重跑不可讓 07:00 health_report 出現兩行。

2026-12-11 HiCloud VM 實況：舊版安裝的那行沒有 BEGIN/END 標記，只刪標記區塊會留下舊行再加一行。
用假的 crontab／install／pip3／mkdir 跑整支腳本（不碰 /opt），看最後寫回的 crontab。
"""
import os
import shutil
import subprocess
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[1] / "external" / "_shared" / "setup_health.sh"
HEALTH = "/opt/external-health/health_report.py"
OTHER = "*/10 * * * * /usr/bin/python3 /opt/ship-ais/ship_ais_collect.py >> /var/log/ship-ais/collect.log 2>&1"


def _gnu_sed() -> bool:
    out = subprocess.run(["sed", "--version"], capture_output=True, text=True)
    return out.returncode == 0 and "GNU" in out.stdout


pytestmark = pytest.mark.skipif(not _gnu_sed() or shutil.which("bash") is None,
                                reason="腳本用 GNU sed -i（VM 與 CI 是 Linux）")


def _run(tmp_path: Path, initial: str) -> str:
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    store = tmp_path / "crontab.txt"
    store.write_text(initial)
    stubs = {
        "crontab": f'if [ "$1" = "-l" ]; then cat "{store}"; else cp "$1" "{store}"; fi',
        "install": "exit 0",
        "pip3": "exit 0",
        "mkdir": "exit 0",
    }
    for name, body in stubs.items():
        p = bin_dir / name
        p.write_text(f"#!/usr/bin/env bash\n{body}\n")
        p.chmod(0o755)
    env = {**os.environ, "PATH": f"{bin_dir}:{os.environ['PATH']}"}
    subprocess.run(["bash", str(SCRIPT)], check=True, env=env, capture_output=True, text=True)
    return store.read_text()


def _health_lines(crontab: str) -> list[str]:
    return [l for l in crontab.splitlines() if HEALTH in l and not l.lstrip().startswith("#")]


def test_legacy_unmarked_line_replaced_not_duplicated(tmp_path):
    legacy = f"{OTHER}\n0 7 * * * /usr/bin/python3 {HEALTH} >> /var/log/external-health/health.log 2>&1\n"
    out = _run(tmp_path, legacy)
    assert len(_health_lines(out)) == 1
    assert OTHER in out


def test_rerun_is_idempotent(tmp_path):
    (tmp_path / "a").mkdir()
    (tmp_path / "b").mkdir()
    once = _run(tmp_path / "a", f"{OTHER}\n")
    twice = _run(tmp_path / "b", once)
    assert len(_health_lines(twice)) == 1
    assert twice.count("external-health cron BEGIN") == 1
    assert OTHER in twice

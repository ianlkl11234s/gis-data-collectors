#!/usr/bin/env python3
"""taichung-microsensors runner 記憶體峰值量測（合成資料；不連網路、不連 DB、不寫 S3）。

用法：python3 measure_peak.py   → 最後一行印 `peak_rss_mb=<數字>`。
走和 cron 相同的路徑：bootstrap 空殼 package → collector.run()（抓取／解析／本機存檔），並載入 runner 實際會用到的
psycopg2、boto3。Linux 讀 /proc/self/status 的 VmHWM（ru_maxrss 對 fork＋exec 的子行程會帶入父行程高水位）；
其他系統退回 ru_maxrss（macOS 為 bytes、已換算）。
實際 cron 輪是「父 runner＋子行程」兩個 process：子行程是本腳本量到的值，父 runner 只多約 15 MB（沒載入 psycopg2／boto3）。
"""
from __future__ import annotations

import os
import resource
import sys
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
_TMP = tempfile.mkdtemp(prefix="taichung_microsensors_peak_")
os.environ["DATA_DIR"] = _TMP
os.environ["SUPABASE_ENABLED"] = "false"
for _k in [k for k in os.environ if k.startswith(("S3_", "AWS_"))]:
    del os.environ[_k]

import taichung_microsensors_run as runner  # noqa: E402

TZ = timezone(timedelta(hours=8))


def peak_rss_mb() -> float:
    try:
        for line in Path("/proc/self/status").read_text().splitlines():
            if line.startswith("VmHWM:"):
                return int(line.split()[1]) / 1024
    except OSError:
        pass
    raw = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return raw / (1024 * 1024) if sys.platform == "darwin" else raw / 1024


class _Resp:
    def __init__(self, payload):
        self._p = payload
        self.status_code = 200
        self.text = ""

    def raise_for_status(self):
        pass

    def json(self):
        return self._p


def run_once() -> dict:
    """1,160 點的 JSON 陣列（量級對齊 2026-11-30 實測 1,157 點）。"""
    from collectors.taichung_microsensors import TaichungMicroSensorCollector
    now = datetime.now(TZ)
    rows = [{"Device": f"GR{i:04d}", "Id": f"GR{i:04d}", "Town": "大雅區", "Landmark": "臺中市某某路口" * 2,
             "CoordinateLatitude": f"{24.0 + (i % 40) * 0.01:.3f}", "Coordinatelongitude": f"{120.5 + (i % 30) * 0.01:.3f}",
             "PM2.5": "12.5", "Temp": "24.1", "Hum": "63",
             "Time": (now - timedelta(minutes=5)).strftime("%Y-%m-%dT%H:%M:%S")} for i in range(1160)]
    c = TaichungMicroSensorCollector()
    c._session.get = lambda *a, **k: _Resp(rows)
    return c.run()

if __name__ == "__main__":
    runner.bootstrap_import_path()
    for mod in ("psycopg2", "boto3"):
        try:
            __import__(mod)
        except ImportError:
            print(f"（未安裝 {mod}，峰值少算其載入量）")
    result = run_once()
    print(f"result keys: {sorted(k for k in result if k != 'data')}")
    print(f"peak_rss_mb={peak_rss_mb():.1f}")

#!/usr/bin/env python3
"""er-hospital runner 記憶體峰值量測（合成資料；不連網路、不連 DB、不寫 S3）。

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
_TMP = tempfile.mkdtemp(prefix="er_hospital_peak_")
os.environ["DATA_DIR"] = _TMP
os.environ["SUPABASE_ENABLED"] = "false"
for _k in [k for k in os.environ if k.startswith(("S3_", "AWS_"))]:
    del os.environ[_k]

import er_hospital_run as runner  # noqa: E402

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
    """22 縣市 × 3 層級的 POST、共約 60 家醫院（量級對齊 collector docstring 的 59 家）。"""
    from collectors.er_hospital_realtime import ERHospitalRealtimeCollector
    now = datetime.now(TZ)
    areas = [{"key": f"縣市{i}", "value": str(i)} for i in range(1, 23)] + [{"key": "請選擇", "value": ""}]
    types = [{"key": "重度級", "value": "1"}, {"key": "中度級", "value": "2"}, {"key": "兒童", "value": "3"}]

    def post_rows(payload):
        a, t = int(payload["AREA_NO"]), int(payload["CONT_TYPE"])
        n = 1 if (a + t) % 2 == 0 else 0
        return {"sysdate": now.strftime("%Y-%m-%d %H:00"), "data": [
            {"hosP_ID": f"{a:02d}{t}{k:03d}", "hosP_NAME": "某某醫院" * 3, "areA_NO_N": str(a),
             "conT_TYPE": str(t), "inform": "x" * 40, "waiT_SEE_CNT": "12", "waiT_BED_CNT": "3",
             "waiT_GENERAL_CNT": "2", "waiT_ICU_CNT": "1", "url": "https://example.invalid/" + "p" * 40}
            for k in range(n * 2)]}

    c = ERHospitalRealtimeCollector()
    c._get = lambda path: areas if path.endswith("SQL0001") else types
    c._post = lambda path, payload: post_rows(payload)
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

#!/usr/bin/env python3
"""HiCloud VM：疾管署登革熱聚集區（dengue）與航港局航船布告（nav）即時快照 → 本機 JSON（S3 正本）＋R2 最新快照。

兩個來源都擋境外 IP（2026-11-21 美國雲端 45 秒逾時），所以放台灣 IP 的 VM。主 repo 的 schema 正本是
collectors/cdc_dengue_cluster.py、collectors/motcmpb_nav_notices.py；解析邏輯是 utils/tw_live_snapshots.py，
部署時把那支檔案 scp 到本目錄（同名 tw_live_snapshots.py），不要另抄。

  python3 collect_tw_snapshots.py dengue   # cron 每日 1 次
  python3 collect_tw_snapshots.py nav      # cron 每小時
  python3 collect_tw_snapshots.py drug     # cron 每 6 小時；食藥署缺藥徵求公告（監看模式用）

本機：/var/lib/tw-live-snapshots/data/<collector>/YYYY/MM/DD/<collector>_HHMM.json（archive_tw_snapshots.py 每日上 S3）。
  - dengue 每輪都存正規化結果＋原始 23 檔（KB 級，空檔日也要留：來源只給近兩週，S3 是唯一的歷史正本）。
  - nav 只在有效布告內容變動時存原檔（約 9 MB）；state/nav_saved_hash 記本機存檔、state/nav_r2_hash 記 R2 發布，
    兩者分開，R2 寫失敗或日後才加金鑰時下一輪會補發。status.json 每輪都寫。
R2：環境檔有 R2_ACCESS_KEY_ID／R2_SECRET_ACCESS_KEY／R2_ENDPOINT_URL／R2_BUCKET 才寫（站主決定的方案 A）；
    沒有就只存本機與 S3、log 記 r2=skipped（方案 B 由別處鏡射）。
"""
from __future__ import annotations

import json
import logging
import os
import ssl
import sys
import time
from datetime import datetime
from pathlib import Path

import requests
from dotenv import load_dotenv
from requests.adapters import HTTPAdapter

APP_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(APP_DIR))
load_dotenv(APP_DIR / ".env")

import tw_live_snapshots as T  # noqa: E402  部署時從主 repo utils/ scp 過來

DATA_DIR = Path(os.environ.get("DATA_DIR", "/var/lib/tw-live-snapshots/data"))
STATE_DIR = Path(os.environ.get("STATE_DIR", "/var/lib/tw-live-snapshots/state"))
NAMES = {"dengue": "cdc_dengue_cluster", "nav": "motcmpb_nav_notices", "drug": "tfda_drug_shortage"}
R2_KEYS = {"dengue": "live/tw/dengue_cluster/", "nav": "live/tw/nav_notices/", "drug": "live/tw/drug_shortage/"}
R2_FILE = {"drug": "latest.json"}  # 其餘是 latest.geojson
R2_CACHE = "public, max-age=600"
RETRY_ATTEMPTS = 3          # 每個請求最多試幾次（含第一次）
RETRY_BACKOFF_S = (5, 15)   # 第 1、2 次失敗後等多久；cron timeout 600 s，總量要壓在其內
UA = "GIS-DataCollectors/1.0 (tw-live-snapshots-vm)"


class _NoStrictTls(HTTPAdapter):
    """保留 CA／主機名驗證，只放寬 VERIFY_X509_STRICT（政府站憑證常缺 SKI）。"""

    def __init__(self):
        self._ctx = ssl.create_default_context()
        if hasattr(ssl, "VERIFY_X509_STRICT"):
            self._ctx.verify_flags &= ~ssl.VERIFY_X509_STRICT
        super().__init__()

    def init_poolmanager(self, connections, maxsize, block=False, **kw):
        kw["ssl_context"] = self._ctx
        return super().init_poolmanager(connections, maxsize, block=block, **kw)


def session() -> requests.Session:
    s = requests.Session()
    s.mount("https://", _NoStrictTls())
    s.headers.update({"User-Agent": UA})
    return s


def get_with_retry(s, url: str, timeout: int):
    """有界重試：逾時／連線錯誤／HTTP 5xx／429 重試（退避），其他 4xx 直接失敗；用完次數照實 raise。"""
    for attempt in range(1, RETRY_ATTEMPTS + 1):
        try:
            r = s.get(url, timeout=timeout)
            r.raise_for_status()
            return r
        except requests.RequestException as e:
            status = getattr(getattr(e, "response", None), "status_code", None)
            transient = status is None or status >= 500 or status == 429
            if attempt >= RETRY_ATTEMPTS or not transient:
                raise
            wait = RETRY_BACKOFF_S[min(attempt, len(RETRY_BACKOFF_S)) - 1]
            logging.warning(f"{url} 第 {attempt} 次失敗（{type(e).__name__} {status or ''}），{wait}s 後重試")
            time.sleep(wait)


def r2_client():
    keys = ("R2_ACCESS_KEY_ID", "R2_SECRET_ACCESS_KEY", "R2_ENDPOINT_URL", "R2_BUCKET")
    if not all(os.environ.get(k) for k in keys):
        return None
    import boto3
    return boto3.client("s3", endpoint_url=os.environ["R2_ENDPOINT_URL"], region_name="auto",
                        aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"],
                        aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"])


def r2_put(r2, key: str, obj) -> None:
    r2.put_object(Bucket=os.environ["R2_BUCKET"], Key=key, CacheControl=R2_CACHE,
                  ContentType="application/json; charset=utf-8",
                  Body=json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))


def write_local(collector: str, now: datetime, payload: dict) -> Path:
    d = DATA_DIR / collector / now.strftime("%Y/%m/%d")
    d.mkdir(parents=True, exist_ok=True)
    path = d / f"{collector}_{now.strftime('%H%M')}.json"
    tmp = path.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(payload, ensure_ascii=False))
    tmp.replace(path)  # 原子寫入，避免歸檔打包到半個檔
    return path


def _read_hash(name: str) -> str | None:
    p = STATE_DIR / f"{name}_hash"
    return p.read_text().strip() if p.exists() else None


def _write_hash(name: str, h: str) -> None:
    STATE_DIR.mkdir(parents=True, exist_ok=True)
    (STATE_DIR / f"{name}_hash").write_text(h)


def run_dengue(s, now):
    files, lm = {}, {}
    for name in T.DENGUE_CITIES + ["all"]:
        r = get_with_retry(s, f"{T.DENGUE_BASE}DengueCluster_{name}.json", timeout=60)
        files[name], lm[name] = r.json(), r.headers.get("Last-Modified")
    fc, st = T.dengue_normalise(files, now.strftime("%Y%m%d"), now.isoformat())
    if st["issues"].get("bad_geometry") or st["all_matches_city_union"] is False:
        raise RuntimeError(f"QA failed: {st['issues']} all_match={st['all_matches_city_union']}")
    st["source_last_modified"] = lm
    # 原始 23 檔一起存（KB 級）：S3 是唯一歷史，正規化邏輯日後改了也能重算
    path = write_local(NAMES["dengue"], now, {"data": [{"geojson": fc, "status": st, "source_files": files}],
                                              "row_count": st["feature_count"], "collected_at": now.isoformat()})
    return fc, st, path, None


def run_nav(s, now):
    r = get_with_retry(s, T.NAV_URL, timeout=180)
    src = r.json()
    latest, _all, st = T.nav_normalise(src, now)
    h = T.content_hash(latest)
    st["content_sha256"] = h
    # 本機存檔與 R2 各記一份雜湊：R2 寫失敗或日後才加金鑰時，下一輪仍會補發
    if _read_hash("nav_saved") == h:
        path = None  # 沒變：不存 9 MB
    else:
        path = write_local(NAMES["nav"], now, {"data": [{"geojson": src, "status": st}], "row_count": st["active_features"],
                                               "collected_at": now.isoformat()})
        _write_hash("nav_saved", h)
    return latest, st, path, h


def run_drug(s, now):
    doc = {**T.drug_shortages(get_with_retry(s, T.DRUG_URL, timeout=60).content.decode("utf-8")), "retrieved_at": now.isoformat()}
    path = write_local(NAMES["drug"], now, {"data": [doc], "row_count": len(doc["shortages"]), "collected_at": now.isoformat()})
    return doc, {"feature_count": len(doc["shortages"]), "newest": doc["newest"]}, path, None


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s", datefmt="%Y-%m-%d %H:%M:%S")
    which = sys.argv[1] if len(sys.argv) > 1 else ""
    if which not in NAMES:
        logging.error("用法：collect_tw_snapshots.py dengue|nav|drug")
        return 2
    now = datetime.now(T.TPE).replace(microsecond=0)
    try:
        return _run(which, now)
    except Exception as e:
        # 失敗留一行固定標記，health_report 才算得到「這輪失敗」（成功行只在完成時才印）
        logging.error(f"{which}: FAILED: {type(e).__name__}: {e}")
        return 1


def _run(which: str, now) -> int:
    fc, st, path, h = {"dengue": run_dengue, "nav": run_nav, "drug": run_drug}[which](session(), now)
    st["retrieved_at"] = now.isoformat()
    r2 = r2_client()
    r2_state = "skipped(no R2 keys)"
    if r2 is not None:
        r2_state = "unchanged"
        if h is None or _read_hash(f"{which}_r2") != h:
            r2_put(r2, R2_KEYS[which] + R2_FILE.get(which, "latest.geojson"), fc)
            if h is not None:
                _write_hash(f"{which}_r2", h)
            r2_state = "published"
        r2_put(r2, R2_KEYS[which] + "status.json", st)  # 每輪都寫：前端靠 retrieved_at 判斷收集器是否還活著
    logging.info(f"{which}: features={st.get('feature_count', st.get('active_features'))} local={path} r2={r2_state}")
    return 0


if __name__ == "__main__":
    sys.exit(main())

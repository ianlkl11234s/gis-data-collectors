"""高公局「交通資料庫」(tisvcloud.freeway.gov.tw) 共用：設定、節流 HTTP、目錄頁解析、版別判斷、狀態檔、S3/R2、執行收據。

注意：import 本模組不讀 .env、不建目錄、不連網（測試與 CI 會直接 import）。環境變數一律在呼叫時才讀（cfg()）。

節流（官方注意事項＋站主要求）：任兩次請求 >= 3 秒、單線程、同網址 >= 40 秒、固定 User-Agent。
「單線程」是跨程序的：每日 tdcs 與長時間 motc20 回補可能同時在跑，所以整個請求（含下載）
包在 state/throttle.lock 的 flock 裡，上次請求結束時間存在 state/throttle.last。
04:20–05:00 官方正把 TDCS 即時版換成更新版：請求迴圈裡遇到這段會睡到 05:00，不只啟動時檢查。
"""
from __future__ import annotations

import email.utils
import fcntl
import gzip
import json
import logging
import lzma
import os
import re
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

TZ = timezone(timedelta(hours=8))
BASE = "https://tisvcloud.freeway.gov.tw/history"
TDCS_URL = f"{BASE}/TDCS"
MOTC20_URL = f"{BASE}/motc20"
GANTRY_TABLE_URL = "https://www.freeway.gov.tw/Download_File_Direct.ashx?id=112&FileConditionsID=1"
USER_AGENT = "GIS-DataCollectors-freeway-tisv-vm/1.0 (research; single-thread; >=3s interval)"
ATTRIBUTION = "交通部高速公路局「交通資料庫」"

MIN_INTERVAL_S = 3.0
SAME_URL_INTERVAL_S = 40.0
MAX_CONSECUTIVE_ERRORS = 3
RETRY_SLEEP_S = 60
QUIET_START, QUIET_END = (4, 20), (5, 0)   # 官方打包時段，不請求

REALTIME, REVISED = "realtime", "revised"
EDITION_LAG_HOURS = 12                      # M03A～M05A：Last-Modified − 檔名時間 > 12h = 更新版
DAILY_BATCH = ("M06A", "M07A", "M08A")      # 隔日 ~06:22 一次產出、D+4 ~04:20–05:00 更新版覆蓋（2026-12-02 實測目錄頁）
HOURLY = ("M06A", "M07A")                   # 每小時一檔；其餘每 5 分一檔
ALL_PRODUCTS = ("M03A", "M04A", "M05A", "M06A", "M07A", "M08A")
REVISION_DAYS = {"M03A": 3, "M04A": 3, "M05A": 3, "M06A": 4, "M07A": 4, "M08A": 4}
FINAL_AGE_DAYS = 5                          # 資料日 +5 天起才可能全部是更新版

INDEX_ROW = re.compile(r'<a href="([^"?]+)">[^<]*</a></td><td[^>]*>([^<]*)</td>')


try:  # 主 repo 用 utils.redact；VM 優先用同目錄 vm_buffer；都沒有就用保守版（舊版 vm_buffer 也不會 import 失敗）
    from utils.redact import redact_secrets
except ImportError:
    try:
        from vm_buffer import redact_secrets
    except ImportError:
        import re as _re

        def redact_secrets(text) -> str:
            return _re.sub(
                r"(?i)([a-z][a-z0-9+.\-]*://)\S+|((?:key|token|secret|passw\w*|auth\w*|sig\w*)\w*\s*[=:]\s*(?:(?:bearer|basic)\s+)?)\S+",
                lambda m: f"{m.group(1)}<URL>" if m.group(1) else f"{m.group(2)}<REDACTED>",
                "" if text is None else str(text))

class TooManyErrors(Exception):
    pass


def cfg() -> dict:
    e = os.environ
    root = Path(e.get("FREEWAY_ROOT", "/var/lib/freeway-tisv"))
    return {
        "data": Path(e.get("DATA_DIR", str(root / "data"))),
        "state": Path(e.get("STATE_DIR", str(root / "state"))),
        "work": Path(e.get("WORK_DIR", str(root / "work"))),
        "bucket": e.get("S3_BUCKET"),
        "region": e.get("S3_REGION", "ap-southeast-2"),
        "r2_prefix": e.get("R2_PREFIX", "freeway-gantry/v1/"),
        "cms_r2_prefix": e.get("CMS_R2_PREFIX", "freeway-cms/v1/"),
        "m06a": e.get("TDCS_M06A_ENABLED", "1") not in ("0", "false", "no", ""),
        "m06a_xz": e.get("M06A_MEMBER_COMPRESSION", "xz") == "xz",
        "keep_days": int(e.get("TDCS_LOCAL_KEEP_DAYS", "0")),
        "m06a_keep_days": int(e.get("TDCS_M06A_LOCAL_KEEP_DAYS", "0")),
        "lookback": int(e.get("TDCS_LOOKBACK_DAYS", "35")),
        "motc20_interval": int(e.get("MOTC20_SAMPLE_MINUTES", "10")),
        "motc20_cms_interval": int(e.get("MOTC20_CMS_SAMPLE_MINUTES", e.get("MOTC20_SAMPLE_MINUTES", "10"))),
        "motc20_vd_interval": int(e.get("MOTC20_VD_SAMPLE_MINUTES", e.get("MOTC20_SAMPLE_MINUTES", "10"))),
        "motc20_catchup_days": int(e.get("MOTC20_CATCHUP_DAYS", "7")),
    }


def enabled_products(c: dict) -> tuple:
    return ALL_PRODUCTS if c["m06a"] else tuple(p for p in ALL_PRODUCTS if p != "M06A")


def now() -> datetime:
    return datetime.now(TZ)


def day_str(d: datetime) -> str:
    return d.strftime("%Y%m%d")


def parse_day(day: str) -> datetime:
    return datetime.strptime(day, "%Y%m%d").replace(tzinfo=TZ)


def in_quiet_window(t: datetime) -> bool:
    return QUIET_START <= (t.hour, t.minute) < QUIET_END


def day_dir(c: dict, collector: str, day: str) -> Path:
    """health_report 的滯留檢查只認 <root>/<collector>/YYYY/MM/DD。"""
    return c["data"] / collector / day[:4] / day[4:6] / day[6:]


# ---------- 目錄頁／版別 ----------
def parse_index(html: str) -> dict:
    """Apache 目錄索引 → {名稱: 修改時間(台北時間)}。icon 欄含 <img>，不會被誤配。"""
    out = {}
    for name, mtime in INDEX_ROW.findall(html):
        try:
            out[name] = datetime.strptime(mtime.strip(), "%Y-%m-%d %H:%M").replace(tzinfo=TZ)
        except ValueError:
            continue
    return out


def edition_of(product: str, last_modified_header, file_ts: datetime):
    """回傳 (版別, Last-Modified)。

    M03A～M05A：Last-Modified − 檔名時間 > 12 小時 = 更新版（原 analytics 規則）。
    M06A～M08A：D+1 06:22 才第一次產出，檔名時間與 Last-Modified 差一天以上，12 小時規則會把初版誤判成更新版；
    改看 Last-Modified 是否 >= D+3 00:00（實測更新版在 D+4 04:20–05:00）。
    """
    if not last_modified_header:
        return None, None
    lm = email.utils.parsedate_to_datetime(last_modified_header).astimezone(TZ)
    if product in DAILY_BATCH:
        d0 = file_ts.replace(hour=0, minute=0, second=0, microsecond=0)
        return (REVISED if lm >= d0 + timedelta(days=3) else REALTIME), lm
    return (REVISED if lm - file_ts > timedelta(hours=EDITION_LAG_HOURS) else REALTIME), lm


# ---------- JSON 狀態 ----------
def load_json(path: Path, default):
    try:
        return json.loads(Path(path).read_text(encoding="utf-8"))
    except (FileNotFoundError, json.JSONDecodeError):
        return default


def save_json(path: Path, obj) -> None:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(obj, ensure_ascii=False, indent=1, sort_keys=True), encoding="utf-8")
    tmp.replace(path)


class JobLock:
    """同一種工作（tdcs／motc20／replay）同時只跑一個；拿不到就回報忙碌、不排隊。"""

    def __init__(self, state_dir: Path, name: str):
        state_dir.mkdir(parents=True, exist_ok=True)
        self.f = open(state_dir / f"job_{name}.lock", "w")
        self.ok = False

    def __enter__(self):
        try:
            fcntl.flock(self.f, fcntl.LOCK_EX | fcntl.LOCK_NB)
            self.ok = True
        except OSError:
            self.ok = False
        return self

    def __exit__(self, *a):
        if self.ok:
            fcntl.flock(self.f, fcntl.LOCK_UN)
        self.f.close()


# ---------- HTTP ----------
class Client:
    """跨程序單線程節流 HTTP。opener／sleep／clock 可注入以便離線測試。"""

    def __init__(self, state_dir: Path, opener=None, sleep=time.sleep, clock=time.time, now_fn=now, quiet=True):
        state_dir.mkdir(parents=True, exist_ok=True)
        self.lock_path = state_dir / "throttle.lock"
        self.last_path = state_dir / "throttle.last"
        self.opener = opener or (lambda req, timeout: urllib.request.urlopen(req, timeout=timeout))
        self.sleep, self.clock, self.now_fn, self.quiet = sleep, clock, now_fn, quiet
        self.last_by_url: dict = {}
        self.errors = 0
        self.n = 0
        self.bytes = 0
        self.log = logging.getLogger("tisv.http")

    def _quiet_wait(self):
        while self.quiet and in_quiet_window(self.now_fn()):
            t = self.now_fn()
            wait = (t.replace(hour=QUIET_END[0], minute=QUIET_END[1], second=0, microsecond=0) - t).total_seconds()
            self.log.info(f"官方打包時段（04:20–05:00），睡 {int(wait)} 秒")
            self.sleep(max(1.0, min(wait, 300)))

    def get(self, url: str, timeout: int = 60, dest: Path | None = None, compress: str = "gz"):
        """回傳 (status, body, headers)。404 → (404, b"", {})。

        dest 不為 None：串流寫入（壓成 gz／xz，tmp＋rename；M06A 單檔解壓後 ~50 MB，VM 只有 ~1 GB RAM），body 回 b""。
        其他錯誤累計，連續 MAX_CONSECUTIVE_ERRORS 次丟 TooManyErrors；每次失敗睡 RETRY_SLEEP_S 後重試同網址。
        """
        while True:
            with open(self.lock_path, "a+") as lf:
                fcntl.flock(lf, fcntl.LOCK_EX)
                try:
                    try:
                        last = float(self.last_path.read_text())
                    except (FileNotFoundError, ValueError):
                        last = 0.0
                    wait = max(last + MIN_INTERVAL_S - self.clock(),
                               self.last_by_url.get(url, 0) + SAME_URL_INTERVAL_S - self.clock())
                    if wait > 0:
                        self.sleep(wait)
                    self._quiet_wait()   # 拿到鎖、節流睡完之後才檢查：睡的時候可能跨進 04:20
                    status, body, headers, err = None, b"", {}, None
                    try:
                        req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
                        with self.opener(req, timeout) as r:
                            status, headers = r.status, dict(r.headers)
                            if dest is None:
                                body = r.read()
                                _check_length(r, len(body))
                                self.bytes += len(body)
                            else:
                                self.bytes += _stream_to(r, dest, compress)
                    except urllib.error.HTTPError as e:
                        status = e.code
                        if status != 404:
                            err = f"HTTP {status}"
                    except Exception as e:  # noqa: BLE001  逾時、連線中斷
                        err = f"{type(e).__name__}: {redact_secrets(e)}"
                    end = self.clock()
                    self.last_by_url[url] = end
                    self.last_path.write_text(repr(end))
                    self.n += 1
                finally:
                    fcntl.flock(lf, fcntl.LOCK_UN)
            if err is None:
                self.errors = 0
                return status, body, headers
            self.errors += 1
            self.log.warning(f"請求失敗 {err} {url}（連續 {self.errors}）")
            if self.errors >= MAX_CONSECUTIVE_ERRORS:
                raise TooManyErrors(err)
            self.sleep(RETRY_SLEEP_S)


def _check_length(resp, n: int) -> None:
    """伺服器宣告 Content-Length 但中途斷線時，urllib 的 read() 可能直接回 EOF 而不丟 IncompleteRead；
    收到的位元組數對不上就丟錯，讓呼叫端走重試／失敗流程，不把截斷檔當成功。"""
    try:
        expected = int((getattr(resp, "headers", None) or {}).get("Content-Length"))
    except (TypeError, ValueError):
        return
    if n != expected:
        raise IncompleteDownload(f"IncompleteRead: 收到 {n} bytes，Content-Length 宣告 {expected}")


class IncompleteDownload(Exception):
    pass


def _stream_to(resp, dest: Path, compress: str) -> int:
    dest = Path(dest)
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_name(dest.name + ".part")
    n = 0
    try:
        with open(tmp, "wb") as raw:
            w = gzip.GzipFile(fileobj=raw, mode="wb", compresslevel=6, mtime=0) if compress == "gz" \
                else lzma.LZMAFile(raw, mode="wb", preset=6) if compress == "xz" else raw
            try:
                while True:
                    chunk = resp.read(1 << 20)
                    if not chunk:
                        break
                    n += len(chunk)
                    w.write(chunk)
            finally:
                if w is not raw:
                    w.close()
        _check_length(resp, n)   # 截斷檔不可升格成正式檔
        tmp.replace(dest)
    finally:
        tmp.unlink(missing_ok=True)
    return n


def write_gz_atomic(dest: Path, data: bytes) -> None:
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_name(dest.name + ".part")
    tmp.write_bytes(data)
    tmp.replace(dest)


# ---------- S3／R2／收據 ----------
def s3_client(c: dict):
    import boto3
    return boto3.client("s3", region_name=c["region"], aws_access_key_id=os.environ.get("S3_ACCESS_KEY"),
                        aws_secret_access_key=os.environ.get("S3_SECRET_KEY"))


def r2_client():
    keys = ("R2_ACCESS_KEY_ID", "R2_SECRET_ACCESS_KEY", "R2_ENDPOINT_URL", "R2_BUCKET")
    if not all(os.environ.get(k) for k in keys):
        return None
    import boto3
    return boto3.client("s3", endpoint_url=os.environ["R2_ENDPOINT_URL"], region_name="auto",
                        aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"],
                        aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"])


def head_size(s3, bucket: str, key: str):
    """物件大小；不存在回 None；其他錯誤照丟（不可把「查不到」當成「不存在」）。"""
    from botocore.exceptions import ClientError
    try:
        return int(s3.head_object(Bucket=bucket, Key=key)["ContentLength"])
    except ClientError as e:
        if e.response["Error"]["Code"] in ("404", "NoSuchKey", "NotFound"):
            return None
        raise


def report_receipt(name: str, success: bool, records: int = 0, error: str | None = None, run: dict | None = None) -> None:
    """寫 metadata.collector_status 收據（best-effort：失敗只記 log，不影響主流程）。"""
    url = os.environ.get("SUPABASE_DB_URL")
    if not url:
        logging.getLogger("tisv").info("SUPABASE_DB_URL 未設定，略過執行收據")
        return
    try:
        import sys
        import psycopg2
        try:
            from run_receipt import report_run
        except ImportError:
            sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "vm_common"))
            from run_receipt import report_run
        conn = psycopg2.connect(url, connect_timeout=10)
        try:
            report_run(conn, name, success, records=records, error=error, run=run)
        finally:
            conn.close()
    except Exception as exc:  # noqa: BLE001
        logging.getLogger("tisv").warning(f"執行收據失敗（不影響主流程）: {redact_secrets(exc)}")

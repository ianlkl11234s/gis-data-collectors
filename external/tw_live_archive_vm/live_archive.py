#!/usr/bin/env python3
"""HiCloud VM：6 組台灣即時資料「只存原始檔」收集器（不寫 Supabase；S3 是歷史正本）。

其中兩組另放一份「最新原始檔」到 R2 給網站 Monitor 讀（R2_LATEST）：正式站主機在境外，直連來源會逾時。

  python3 live_archive.py tpe_flights          # 桃機航班 CSV，cron 每 5 分
  python3 live_archive.py tymc_trains          # 桃捷列車位置 JSON，cron 每 1 分
  python3 live_archive.py wra_catchment_rain   # 水利署集水區雨量 3 份 JSON，cron 每 6 小時
  python3 live_archive.py office_queues        # 新北戶政＋外交部領事局等候人數，上班時間每 5 分
  python3 live_archive.py yushan_trails        # 玉山路線狀態 JSON，cron 每小時
  python3 live_archive.py wra_river_alert_levels  # 水利署河川警戒水位 JSON，cron 每 6 小時

只用標準函式庫（VM 1 核 920 MB，忙時可用不到 300 MB）。每個來源一次跑完就結束，不常駐。

本機：<DATA_DIR>/<source>/YYYY/MM/DD/（日期為台北時間）
  <source>_<UTC 時間 YYYYmmddTHHMMSSZ>[_<part>].<ext>.gz   來源回應的原始位元組（gzip 壓縮、內容一字不改）
  heartbeat.jsonl                                          每輪一行（UTC 明確標 Z）：saved／unchanged／empty_ok／failed
archive_live_archive.py 每日把早於保留期的日期目錄打包上 S3。

規則：
  - 失敗、空回應、HTML 攔截頁、格式不符 → 該 part 標 failed，不存檔、不動 state 的 hash（好資料不被蓋），整輪 exit 1；
  - 內容 sha256 與上次存檔相同 → 不重存，但 heartbeat 記 unchanged，所以「沒變」和「沒抓」分得出來；
    每個台北日的第一份好內容一定存（讓每天的 tarball 自足）；
  - 只抓 https 且主機在各來源白名單內的網址（redirect 也逐跳檢查）。
"""
from __future__ import annotations

import csv
import gzip
import hashlib
import hmac
import io
import json
import logging
import os
import re
import ssl
import sys
import time
import zlib
import xml.etree.ElementTree as ET
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Callable, Optional
from urllib import error, parse, request

try:  # VM 有 python-dotenv；沒有也能跑（環境變數照樣可用）
    from dotenv import load_dotenv
    load_dotenv(Path(__file__).resolve().parent / ".env")
except ImportError:  # pragma: no cover
    pass

TPE = timezone(timedelta(hours=8))
UTC = timezone.utc
DATA_DIR = Path(os.environ.get("DATA_DIR", "/var/lib/tw-live-archive/data"))
STATE_DIR = Path(os.environ.get("STATE_DIR", "/var/lib/tw-live-archive/state"))
UA = "GIS-DataCollectors/1.0 (tw-live-archive-vm)"
MAX_BODY = 8 * 1024 * 1024          # 單一回應（傳輸與解壓後）上限；最大的 178989 解壓後約 2.1 MB
HEARTBEAT = "heartbeat.jsonl"

# 桃捷收班時段（台北時間）：此段內「有效 JSON 但 0 列車」視為收班、不是錯誤。未在夜間實測，見 README「沒驗到」。
TYMC_OFF_SERVICE = ((0, 0), (5, 30))

# 新北戶政索引裡的各所網址：只發 https，且主機必須逐一列在此清單（不用萬用字元）。
# 2026-12-18 索引 28 列：3 列本來就是 https（sdcsolution.com.tw），25 列是 http://*.url.tw（Big5）；
# 站主實測這些 url.tw 主機換成 https 全部回 200（http 會 302）。白名單內主機的 http 網址升級成 https 再抓；
# 不在清單的新主機照舊略過並記入 heartbeat。
OFFICE_HOSTS = frozenset({
    "www.sdcsolution.com.tw",
    "www.jinshan.url.tw", "www.linkou.url.tw", "www.ntpc517.url.tw", "www.sanxia.url.tw", "www.shulin.url.tw",
    "www.sindian.url.tw", "www.taishan.url.tw", "www.tamsuihousehold.url.tw", "www.tpc503.url.tw",
    "www.tpc510.url.tw", "www.tpclujhou.url.tw", "www.wugu.url.tw", "www.xinzhuang.url.tw",
    "www.xizhiris.url.tw", "www.ydhro.url.tw", "www.yingge.url.tw", "www.zhon.url.tw",
})
OFFICE_GAP_S = 0.3                  # 同一輪各請求之間的間隔
OFFICE_TIMEOUT_S = 8                # 單一戶政所請求逾時（不重試，下一輪 5 分鐘後再來）
RUN_BUDGET_S = {"office_queues": 180, "wra_catchment_rain": 840}   # 整輪時間預算；wrapper 的 timeout 是 240／900 秒，SIGTERM 不會跑 finally
OFFICE_FAIL_RATIO = 0.2             # 各所失敗比例超過這個才算整組告警（exit 1）

# 每輪抓到驗證過的好內容就覆寫一份（沒變也寫）：物件的 Last-Modified＝最後一次抓成功的時間，網站據此判斷是否過期。
R2_KEYS = ("R2_ACCESS_KEY_ID", "R2_SECRET_ACCESS_KEY", "R2_ENDPOINT_URL", "R2_BUCKET")
R2_LATEST = {
    "tpe_flights": ("live/tw/tpe_flights/latest.csv", "text/csv; charset=utf-8"),
    "wra_river_alert_levels": ("live/tw/wra_river_alert_levels/latest.json", "application/json; charset=utf-8"),
}
INDEX_URL = "https://data.ntpc.gov.tw/api/datasets/3121c2fa-feac-487b-8495-731830a43b0f/csv/file"
BOCA_URL = "https://www.boca.gov.tw/sp-wain-board-rss-1.xml"


class FetchError(Exception):
    """網路／HTTP 層失敗。"""


class ValidationError(Exception):
    """抓到了但內容不是預期的（空、HTML 攔截頁、格式不符）。"""


@dataclass
class Resp:
    status: int
    body: bytes
    headers: dict = field(default_factory=dict)


@dataclass
class PartSpec:
    name: str                       # 檔名／state 用；單檔來源為 ""
    url: str
    ext: str
    validate: Callable[[bytes, datetime], dict]
    hosts: frozenset
    attempts: int = 2
    timeout: int = 40


# ─── HTTP（標準函式庫）───────────────────────────────────────────────────────

def _ssl_context() -> ssl.SSLContext:
    ctx = ssl.create_default_context()           # 保留 CA／主機名驗證
    if hasattr(ssl, "VERIFY_X509_STRICT"):        # 政府站憑證常缺 SKI，只放寬這一項
        ctx.verify_flags &= ~ssl.VERIFY_X509_STRICT
    return ctx


def check_url(url: str, hosts: frozenset) -> None:
    p = parse.urlsplit(url)
    if p.scheme != "https":
        raise FetchError(f"只允許 https：{p.scheme or '?'}://{p.hostname}")
    if (p.hostname or "").lower() not in hosts:
        raise FetchError(f"主機不在白名單：{p.hostname}")


class _SafeRedirect(request.HTTPRedirectHandler):
    def __init__(self, hosts):
        self._hosts = hosts

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        check_url(newurl, self._hosts)            # redirect 每一跳都要過白名單
        return super().redirect_request(req, fp, code, msg, headers, newurl)


def _read_capped(fp, limit: int) -> bytes:
    data = fp.read(limit + 1)
    if len(data) > limit:
        raise FetchError(f"回應超過上限 {limit} bytes")
    return data


def _gunzip_capped(data: bytes, limit: int) -> bytes:
    d = zlib.decompressobj(16 + zlib.MAX_WBITS)
    out = d.decompress(data, limit + 1)
    if len(out) > limit or d.unconsumed_tail:
        raise FetchError(f"解壓後超過上限 {limit} bytes")
    return out


def http_get(url: str, hosts: frozenset, timeout: int = 40, attempts: int = 2) -> Resp:
    """有界重試：逾時／連線錯誤／5xx／429 重試（退避 3、8 秒），其他 4xx 直接失敗；用完次數照實 raise。"""
    check_url(url, hosts)
    opener = request.build_opener(request.HTTPSHandler(context=_ssl_context()), _SafeRedirect(hosts))
    req = request.Request(url, headers={"User-Agent": UA, "Accept-Encoding": "gzip", "Accept": "*/*"})
    last: Optional[Exception] = None
    for i in range(1, attempts + 1):
        try:
            with opener.open(req, timeout=timeout) as r:
                body = _read_capped(r, MAX_BODY)
                if (r.headers.get("Content-Encoding") or "").lower() == "gzip":
                    body = _gunzip_capped(body, MAX_BODY)
                return Resp(r.status, body, dict(r.headers))
        except error.HTTPError as e:
            last = FetchError(f"HTTP {e.code}")
            if e.code < 500 and e.code != 429:
                raise last
        except FetchError:
            raise
        except (error.URLError, OSError, zlib.error, TimeoutError) as e:
            last = FetchError(f"{type(e).__name__}: {e}")
        if i < attempts:
            wait = (3, 8)[min(i, 2) - 1]
            logging.warning(f"{url} 第 {i} 次失敗（{last}），{wait}s 後重試")
            time.sleep(wait)
    raise last  # type: ignore[misc]


# ─── 驗證：解析成預期形狀才算好資料（HTTP 200 不夠，攔截頁也是 200）──────────────

def _text(body: bytes) -> str:
    if not body or not body.strip():
        raise ValidationError("空回應")
    for enc in ("utf-8-sig", "cp950"):
        try:
            return body.decode(enc)
        except UnicodeDecodeError:
            continue
    raise ValidationError("無法解碼（非 UTF-8 也非 Big5）")


def _reject_html(txt: str) -> None:
    head = txt.lstrip()[:200].lower()
    if head.startswith("<!doctype html") or head.startswith("<html") or "<body" in head:
        raise ValidationError("HTML 頁面（疑似防火牆／錯誤攔截頁）")


def _json(body: bytes):
    txt = _text(body)
    _reject_html(txt)
    try:
        return json.loads(txt)
    except ValueError as e:
        raise ValidationError(f"不是 JSON：{e}")


def _need_keys(row, keys, what: str) -> None:
    if not isinstance(row, dict) or not set(keys) <= set(row):
        raise ValidationError(f"{what} 缺欄位：{sorted(set(keys) - set(row)) if isinstance(row, dict) else type(row).__name__}")


FLIGHT_COLS = ("航廈", "方向", "航空公司代碼", "班次", "表訂日期", "表訂時間", "預計日期", "預計時間")
FLIGHT_MIN_ROWS = 100               # 2026-12-18 實測 2,583 筆（整日表）


def validate_flights(body: bytes, now: datetime) -> dict:
    txt = _text(body)
    _reject_html(txt)
    rd = csv.reader(io.StringIO(txt))
    header = next(rd, None)
    if not header or not set(FLIGHT_COLS) <= set(header):
        raise ValidationError(f"CSV 表頭不符：{(header or [])[:6]}")
    n = bad = 0
    for row in rd:
        n += 1
        bad += len(row) != len(header)
    if n < FLIGHT_MIN_ROWS:
        raise ValidationError(f"列數過少：{n}（< {FLIGHT_MIN_ROWS}）")
    if bad > n // 50:
        raise ValidationError(f"欄數不一致的列過多：{bad}/{n}")
    return {"rows": n}


def _in_off_service(now: datetime) -> bool:
    t = now.astimezone(TPE)
    cur = (t.hour, t.minute)
    return TYMC_OFF_SERVICE[0] <= cur < TYMC_OFF_SERVICE[1]


def validate_trains(body: bytes, now: datetime) -> dict:
    obj = _json(body)
    if not isinstance(obj, dict):
        raise ValidationError(f"預期 JSON 物件，實得 {type(obj).__name__}")
    trains = {k: v for k, v in obj.items() if k.startswith("TRAIN_")}
    if len(trains) != len(obj):
        raise ValidationError(f"出現非 TRAIN_ 開頭的鍵：{[k for k in obj if not k.startswith('TRAIN_')][:3]}")
    if not trains:
        if _in_off_service(now):
            return {"empty_ok": True, "trains": 0}
        raise ValidationError("營運時段內 0 列車（有效 JSON 但空物件）")
    for k, v in trains.items():
        _need_keys(v, ("Datetime", "CarNo", "Direction", "Location"), k)
    return {"trains": len(trains), "latest_ts": max(v["Datetime"] for v in trains.values())}


WRA_KEYS = ("locationid", "stationname", "date", "time", "value")
ALERT_MIN_ROWS = 100                # 2026-12-22 實測 200 站
WRA_MIN_ROWS = 100                  # 2026-12-18 實測 178988=598、178989=7,566、178990=676 列（26 個時次）


def validate_wra(body: bytes, now: datetime) -> dict:
    rows = _json(body)
    if not isinstance(rows, list):
        raise ValidationError(f"預期 JSON 陣列，實得 {type(rows).__name__}")
    if len(rows) < WRA_MIN_ROWS:
        raise ValidationError(f"列數過少：{len(rows)}（< {WRA_MIN_ROWS}）")
    _need_keys(rows[0], WRA_KEYS, "第 1 列")
    _need_keys(rows[-1], WRA_KEYS, "最後 1 列")
    slots = {(r.get("date"), r.get("time")) for r in rows if isinstance(r, dict)}
    latest = max((f"{d} {t}" for d, t in slots if d and t), default=None)
    return {"rows": len(rows), "time_slots": len(slots), "latest_obs": latest}


def validate_alert_levels(body: bytes, now: datetime) -> dict:
    rows = _json(body)
    if not isinstance(rows, list) or len(rows) < ALERT_MIN_ROWS:
        raise ValidationError(f"預期至少 {ALERT_MIN_ROWS} 列的 JSON 陣列")
    for r in rows:
        _need_keys(r, ("流域名稱", "水位站名", "一級警戒水位", "二級警戒水位", "三級警戒水位"), "警戒水位列")
    return {"rows": len(rows)}


def validate_trails(body: bytes, now: datetime) -> dict:
    rows = _json(body)
    if not isinstance(rows, list) or not rows:
        raise ValidationError("預期非空 JSON 陣列")
    _need_keys(rows[0], ("Agency_Codes", "mainname", "name", "linestatus"), "第 1 列")
    return {"rows": len(rows)}


def validate_office_index(body: bytes, now: datetime) -> dict:
    txt = _text(body)
    _reject_html(txt)
    rd = csv.DictReader(io.StringIO(txt))
    if not rd.fieldnames or not {"household_registration_office", "waiting_number"} <= set(rd.fieldnames):
        raise ValidationError(f"CSV 表頭不符：{rd.fieldnames}")
    rows = list(rd)
    if len(rows) < 10:
        raise ValidationError(f"索引列數過少：{len(rows)}")
    return {"rows": len(rows)}


def validate_office(body: bytes, now: datetime) -> dict:
    arr = _json(body)
    if not isinstance(arr, list) or not arr:
        raise ValidationError("預期非空 JSON 陣列")
    _need_keys(arr[0], ("Department", "Services"), "第 1 項")
    if not isinstance(arr[0]["Services"], list):
        raise ValidationError("Services 不是陣列")
    return {"services": len(arr[0]["Services"])}


def validate_boca(body: bytes, now: datetime) -> dict:
    txt = _text(body)
    _reject_html(txt)
    try:
        root = ET.fromstring(txt)
    except ET.ParseError as e:
        raise ValidationError(f"不是 XML：{e}")
    if root.tag != "rss":
        raise ValidationError(f"根節點不是 rss：{root.tag}")
    items = root.findall("./channel/item")
    if not items or not all(i.findtext("location") for i in items):
        raise ValidationError("RSS 沒有含 location 的 item")
    return {"items": len(items)}


# ─── 來源定義 ────────────────────────────────────────────────────────────────

WRA_BASE = "https://opendata.wra.gov.tw/api/v2/"
WRA_HOSTS = frozenset({"opendata.wra.gov.tw"})
# 網址不可帶 sort=（會被防火牆擋），只用 ?format=JSON
WRA_PARTS = (
    ("178988", "01a17b32-9024-7e7c-90fe-d04b9b17b957"),   # 水庫集水區
    ("178989", "01a17b56-ba21-72cd-ae77-3d058fe5680f"),   # 水位站上游集水區
    ("178990", "01a17b51-f15f-7def-9651-aa007ac44286"),   # 流域集水區
)

SIMPLE = {
    "tpe_flights": [PartSpec("", "https://odp.taoyuan-airport.com/dataset/2025102001?format=csv", "csv",
                             validate_flights, frozenset({"odp.taoyuan-airport.com"}), attempts=2, timeout=60)],
    "tymc_trains": [PartSpec("", "https://opendata.tycg.gov.tw/api/dataset/b03a2548-dfe2-489d-93c5-5f299d1985fa/"
                               "resource/d089e271-cb18-4be9-8bd8-d85f7e4767a2/download", "json",
                             validate_trains, frozenset({"opendata.tycg.gov.tw"}), attempts=2, timeout=17)],
    "wra_catchment_rain": [PartSpec(pid, f"{WRA_BASE}{uuid}?format=JSON", "json", validate_wra, WRA_HOSTS,
                                    attempts=3, timeout=90) for pid, uuid in WRA_PARTS],
    "yushan_trails": [PartSpec("", "https://opdadm.moi.gov.tw/api/v1/no-auth/resource/api/dataset/"
                                 "B64F030D-ADFD-46AC-9A35-71D6712AD63A/resource/BB2E39A9-CF92-4F26-8A6D-D45FF06A5B29/download",
                               "json", validate_trails, frozenset({"opdadm.moi.gov.tw"}), attempts=3, timeout=60)],
    "wra_river_alert_levels": [PartSpec("", f"{WRA_BASE}39ad439a-f7aa-4fd4-b1a7-e4622852cc69?format=JSON", "json",
                                        validate_alert_levels, WRA_HOSTS, attempts=3, timeout=60)],
}
GAP_S = {"wra_catchment_rain": 2.0, "office_queues": OFFICE_GAP_S}
SOURCES = tuple(SIMPLE) + ("office_queues",)


def _office_spec(name: str, url: str) -> PartSpec:
    return PartSpec(name, url, "json", validate_office, OFFICE_HOSTS, attempts=1, timeout=OFFICE_TIMEOUT_S)


def office_specs_from_index(body: bytes) -> tuple[list[PartSpec], list[dict], list[dict]]:
    """索引 CSV → (可抓的各所 PartSpec, 依規則略過的清單, 共用同一網址的清單)。

    白名單內主機的 http 網址升級成 https（`upgraded_from` 記原網址）；其餘非 https 或不在白名單的略過。
    """
    rows = list(csv.DictReader(io.StringIO(_text(body))))
    specs, skipped, shared, owner, used = [], [], [], {}, set()
    for r in rows:
        raw = (r.get("waiting_number") or "").strip()
        office = (r.get("household_registration_office") or "").strip()
        if not raw:
            skipped.append({"office": office, "url": raw, "reason": "empty_url"})
            continue
        p = parse.urlsplit(raw)
        url = parse.urlunsplit(("https",) + tuple(p)[1:]) if p.scheme == "http" and (p.hostname or "").lower() in OFFICE_HOSTS else raw
        if url in owner:
            shared.append({"url": url, "offices": [owner[url], office]})
            continue
        try:
            check_url(url, OFFICE_HOSTS)
        except FetchError as e:
            skipped.append({"office": office, "url": raw, "reason": str(e)})
            continue
        owner[url] = office
        stem = re.sub(r"[^A-Za-z0-9_-]", "_", Path(parse.urlsplit(url).path).stem) or "office"
        name, i = stem, 2
        while name in used:
            name, i = f"{stem}-{i}", i + 1
        used.add(name)
        specs.append(_office_spec(name, url))
    return specs, skipped, shared


# ─── 最新檔放 R2（S3 相容 API、SigV4；不用 boto3，省 VM 記憶體）─────────────────

class _NoRedirect(request.HTTPRedirectHandler):
    def redirect_request(self, *a, **k):          # 帶簽章的請求不跟轉址
        return None


def r2_put(key: str, body: bytes, ctype: str, now: datetime, timeout: int = 20) -> None:
    ak, sk, endpoint, bucket = (os.environ[k] for k in R2_KEYS)
    p = parse.urlsplit(endpoint)
    if p.scheme != "https" or not p.hostname:
        raise FetchError("R2 端點必須是 https")
    path = parse.quote(f"/{bucket}/{key}")
    amz = now.astimezone(UTC).strftime("%Y%m%dT%H%M%SZ")
    scope = f"{amz[:8]}/auto/s3/aws4_request"
    sha = hashlib.sha256(body).hexdigest()
    signed = {"cache-control": "public, max-age=60", "content-type": ctype, "host": p.netloc,
              "x-amz-content-sha256": sha, "x-amz-date": amz}
    names = ";".join(signed)                      # 已照字母排序
    canonical = "\n".join(["PUT", path, "", *(f"{k}:{v}" for k, v in signed.items()), "", names, sha])
    to_sign = "\n".join(["AWS4-HMAC-SHA256", amz, scope, hashlib.sha256(canonical.encode()).hexdigest()])
    k = ("AWS4" + sk).encode()
    for part in (amz[:8], "auto", "s3", "aws4_request"):
        k = hmac.new(k, part.encode(), hashlib.sha256).digest()
    sig = hmac.new(k, to_sign.encode(), hashlib.sha256).hexdigest()
    headers = {n: v for n, v in signed.items() if n != "host"}
    headers["Authorization"] = f"AWS4-HMAC-SHA256 Credential={ak}/{scope}, SignedHeaders={names}, Signature={sig}"
    req = request.Request(f"https://{p.netloc}{path}", data=body, method="PUT", headers=headers)
    opener = request.build_opener(request.HTTPSHandler(context=_ssl_context()), _NoRedirect())
    with opener.open(req, timeout=timeout) as r:
        r.read()


def publish_latest(source: str, body: bytes) -> dict:
    """好內容覆寫 R2 最新檔；沒設金鑰就略過。失敗記 failed（讓整輪告警），不影響已落地的原始檔。永不 raise。"""
    ent = {"part": "r2"}
    if not all(os.environ.get(k) for k in R2_KEYS):
        return {**ent, "status": "skipped"}
    key, ctype = R2_LATEST[source]
    for i in (1, 2):
        try:
            r2_put(key, body, ctype, datetime.now(UTC))
            return {**ent, "status": "published", "key": key}
        except (OSError, FetchError, ValueError) as e:      # URLError／HTTPError 都是 OSError
            err = f"HTTP {e.code}" if isinstance(e, error.HTTPError) else type(e).__name__
        if i == 1:
            time.sleep(2)
    return {**ent, "status": "failed", "error": f"R2 寫入失敗：{err}"}


# ─── 狀態、存檔、心跳 ────────────────────────────────────────────────────────

def _utc_iso(dt: datetime) -> str:
    return dt.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def load_state(source: str) -> dict:
    p = STATE_DIR / f"{source}.json"
    try:
        s = json.loads(p.read_text())
        return s if isinstance(s, dict) else {}
    except FileNotFoundError:
        return {}
    except ValueError:
        logging.warning(f"{p} 壞掉，視為空（下一輪會多存一份，不丟資料）")
        return {}


def save_state(source: str, state: dict) -> None:
    STATE_DIR.mkdir(parents=True, exist_ok=True)
    p = STATE_DIR / f"{source}.json"
    tmp = p.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(state, ensure_ascii=False, indent=1))
    tmp.replace(p)


def day_dir(source: str, now: datetime) -> Path:
    return DATA_DIR / source / now.astimezone(TPE).strftime("%Y/%m/%d")


def save_raw(source: str, part: str, ext: str, now: datetime, body: bytes) -> Path:
    d = day_dir(source, now)
    d.mkdir(parents=True, exist_ok=True)
    stamp = now.astimezone(UTC).strftime("%Y%m%dT%H%M%SZ")
    path = d / f"{source}_{stamp}{('_' + part) if part else ''}.{ext}.gz"
    tmp = path.with_name(path.name + ".tmp")
    with tmp.open("wb") as f:
        f.write(gzip.compress(body, compresslevel=6, mtime=int(now.timestamp())))
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)       # 原子寫入，歸檔不會打包到半個檔；state 只在這之後才更新
    return path


def append_heartbeat(source: str, now: datetime, record: dict) -> None:
    d = day_dir(source, now)
    d.mkdir(parents=True, exist_ok=True)
    with (d / HEARTBEAT).open("a", encoding="utf-8") as f:
        f.write(json.dumps(record, ensure_ascii=False, separators=(",", ":")) + "\n")


def process_part(source: str, spec: PartSpec, now: datetime, state: dict) -> tuple[dict, Optional[bytes]]:
    """抓一個 part、驗證、決定存或不存。回 (heartbeat 項目, 好資料位元組或 None)。永不 raise。"""
    ent: dict = {"part": spec.name or source}
    parts = state.setdefault("parts", {})
    ps = parts.setdefault(spec.name or "_", {})
    try:
        resp = http_get(spec.url, spec.hosts, spec.timeout, spec.attempts)
        ent["http_status"] = resp.status
        body = resp.body
        info = spec.validate(body, now)
    except (FetchError, ValidationError) as e:
        ent.update(status="failed", error=f"{type(e).__name__}: {e}"[:300])
        return ent, None
    sha = hashlib.sha256(body).hexdigest()
    ent.update(sha256=sha, bytes=len(body), **{k: v for k, v in info.items() if k != "empty_ok"})
    ps["last_ok_utc"] = _utc_iso(now)
    if info.get("empty_ok"):
        ent["status"] = "empty_ok"          # 收班時段的空物件：記心跳，不存檔、不動 hash
        return ent, body
    today = now.astimezone(TPE).strftime("%Y-%m-%d")
    if ps.get("sha256") == sha and ps.get("last_saved_day") == today:
        ent["status"] = "unchanged"
        return ent, body
    path = save_raw(source, spec.name, spec.ext, now, body)
    if ps.get("sha256") != sha:
        ps["last_change_utc"] = _utc_iso(now)
    ps.update(sha256=sha, last_saved_utc=_utc_iso(now), last_saved_day=today)
    ent.update(status="saved", file=path.name)
    return ent, body


def _verdict(source: str, results: list[dict], had_cache: bool) -> tuple[str, list[dict], list[dict]]:
    """回 (status, 失敗項, 讓整輪 exit 1 的項目)。office_queues 容忍少數小站失敗（partial、exit 0）；其他來源任一失敗即 failed。"""
    failed = [r for r in results if r["status"] == "failed"]
    if not failed:
        return "ok", failed, []
    if source != "office_queues":
        return "failed", failed, failed
    hard = [r for r in failed if r["part"] == "boca" or (r["part"] == "index" and not had_cache)]
    offices = [r for r in results if r["part"] not in ("index", "boca")]
    bad = [r for r in offices if r["status"] == "failed"]
    if offices and len(bad) / len(offices) > OFFICE_FAIL_RATIO:
        hard += bad
    return ("failed" if hard else "partial"), failed, hard


def run_source(source: str, now: Optional[datetime] = None) -> int:
    now = (now or datetime.now(UTC)).replace(microsecond=0)
    t0 = time.monotonic()
    state = load_state(source)
    had_cache = bool(state.get("offices"))
    results: list[dict] = []
    extra: dict = {}
    gap = GAP_S.get(source, 0.0)
    budget = RUN_BUDGET_S.get(source)
    try:
        if source == "office_queues":
            specs = _office_plan(now, state, results, extra, gap)
        else:
            specs = SIMPLE[source]
        for i, spec in enumerate(specs):
            if budget and time.monotonic() - t0 > budget:
                results.append({"part": spec.name or source, "status": "failed",
                                "error": f"budget: 整輪超過 {budget} 秒，未抓取"})
                extra["budget_exhausted"] = True
                continue
            if gap and (i or results):
                time.sleep(gap)
            ent, body = process_part(source, spec, now, state)
            results.append(ent)
            if body is not None and source in R2_LATEST:
                results.append(publish_latest(source, body))
    finally:
        save_state(source, state)
    status, failed, hard = _verdict(source, results, had_cache)
    rec = {"run_at_utc": _utc_iso(now), "source": source,
           "status": status, "elapsed_s": round(time.monotonic() - t0, 2),
           "parts": results, **extra}
    try:
        append_heartbeat(source, now, rec)
    except OSError as e:
        logging.error(f"{source}: heartbeat 寫入失敗：{e}")
        hard = hard or [{"part": "heartbeat"}]
    counts = {}
    for r in results:
        counts[r["status"]] = counts.get(r["status"], 0) + 1
    summary = " ".join(f"{k}={v}" for k, v in sorted(counts.items()))
    total = sum(r.get("bytes", 0) for r in results)
    if hard:
        logging.error(f"{source}: FAILED: {summary} bytes={total} " + "; ".join(
            f"{r['part']}: {r.get('error', 'heartbeat')}" for r in hard))
        return 1
    # partial 仍印 ok 行（health_report 的成功／輪次判讀不用改），另印一行 WARNING 列出壞掉的小站
    logging.info(f"{source}: ok {summary} bytes={total} elapsed={rec['elapsed_s']}s"
                 + (f" skipped_policy={extra['skipped_policy']}" if extra.get("skipped_policy") else ""))
    if failed:
        logging.warning(f"{source}: partial: " + "; ".join(f"{r['part']}: {r.get('error')}" for r in failed))
    return 0


def _office_plan(now, state, results, extra, gap) -> list[PartSpec]:
    """索引一個台北日抓一次（成功後快取各所網址）；失敗時沿用快取、並把索引 failed 記入本輪。"""
    today = now.astimezone(TPE).strftime("%Y-%m-%d")
    idx_spec = PartSpec("index", INDEX_URL, "csv", validate_office_index, frozenset({"data.ntpc.gov.tw"}),
                        attempts=2, timeout=15)
    if state.get("index_day") != today:
        ent, body = process_part("office_queues", idx_spec, now, state)
        results.append(ent)
        if body is not None:
            specs, skipped, shared = office_specs_from_index(body)
            state["index_day"] = today
            state["offices"] = [{"name": s.name, "url": s.url} for s in specs]
            state["skipped_policy"] = skipped
            state["shared_urls"] = shared
    cached = [_office_spec(o["name"], o["url"]) for o in state.get("offices", [])]
    # 每輪都在心跳記略過數；清單本身只在抓到索引那一輪附上（避免每 5 分重複 25 行）
    extra["skipped_policy"] = len(state.get("skipped_policy", []))
    if any(r["part"] == "index" and r["status"] != "failed" for r in results):
        extra["skipped_policy_detail"] = state.get("skipped_policy", [])
        extra["shared_urls"] = state.get("shared_urls", [])     # 哪幾所共用同一網址（只會抓一次）
    boca = PartSpec("boca", BOCA_URL, "xml", validate_boca, frozenset({"www.boca.gov.tw"}), attempts=2, timeout=15)
    return [boca] + cached      # 領事局先抓（它失敗會讓整輪告警），預算用盡時被砍的是排在後面的小站


def main(argv: list[str]) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s", datefmt="%Y-%m-%d %H:%M:%S")
    if len(argv) != 2 or argv[1] not in SOURCES:
        logging.error(f"用法：live_archive.py {'|'.join(SOURCES)}")
        return 2
    try:
        return run_source(argv[1])
    except Exception as e:  # 失敗留一行固定標記，health_report 才算得到「這輪失敗」
        logging.error(f"{argv[1]}: FAILED: {type(e).__name__}: {e}")
        return 1


if __name__ == "__main__":
    sys.exit(main(sys.argv))

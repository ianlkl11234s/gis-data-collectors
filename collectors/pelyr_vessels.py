"""日本周邊即時船位（Pelyr HTTPS API，免費方案）→ live.pelyr_vessels_current（只留每艘最新一筆）。

來源：GET https://api.pelyr.com/v1/vessels?bbox=<西,南,東,北>&max=1000，header `Authorization: Bearer`。
  回 {"vessels": [{"mmsi", "position": {...}, "static": {...}}], "truncated": bool}；每次最多 1,000 艘。
額度：免費方案每帳號每分鐘 2 次（所有 key 共用）→ 每次呼叫間隔至少 31 秒；同一把 key 不要拿去別處輪詢。
切格：先打 SEED_BOXES，回 truncated=true 就把該格對半切再打，直到不截斷或用完 PELYR_VESSELS_MAX_CALLS。
  用完仍有截斷格 → 照寫已拿到的船，result 的 truncated_boxes 記下是哪幾格（不當成完整）。

⚠️ 授權（Pelyr Data Licence 2.0，2026-12-24 讀原文）：免費方案只能非商用、畫面要標
  "AIS data from Pelyr (pelyr.com), Pelyr Data Licence 2.0"；§3.3 不得以檔案或會回傳船位的介面提供給第三人。
  → 不寫公開 R2、不給 AI 倉庫／MCP；前端只走站主限定 RPC（gis-platform mig 597）。
覆蓋：岸台為主。沖繩到九州之間幾乎沒有船，是收不到訊號，不是沒有船。
健康：任一格非 200 或格式不對 → raise（整輪不寫）；全部 0 艘也 raise。
"""
from __future__ import annotations

import time
from datetime import datetime, timedelta, timezone
from typing import Callable, Optional

import requests

import config
from collectors.base import BaseCollector

API_URL = "https://api.pelyr.com/v1/vessels"
PAGE_MAX = 1000
MIN_CALL_GAP_SEC = 31.0
# 西, 南, 東, 北：九州與瀨戶內海／本州中部與關東／東北與北海道（邊界相接，重複的船用 MMSI 去重）
SEED_BOXES = ((128.5, 30.0, 137.0, 36.0), (137.0, 30.0, 146.0, 36.0), (135.0, 36.0, 146.0, 46.0))
MAX_RETRIES = 2  # 暫時性失敗（逾時／連線／429／5xx）每格最多再試 2 次；每次嘗試都算進 MAX_CALLS
RETRY_AFTER_CAP_SEC = 60.0  # Retry-After 照辦但最多等這麼久（COLLECT_TIMEOUT 要蓋得住）
MAX_AGE = timedelta(hours=1)
MAX_FUTURE = timedelta(minutes=10)


def split_box(box: tuple) -> list[tuple]:
    """把一格沿較長的一邊對半切。"""
    w, s, e, n = box
    if e - w >= n - s:
        m = (w + e) / 2
        return [(w, s, m, n), (m, s, e, n)]
    m = (s + n) / 2
    return [(w, s, e, m), (w, m, e, n)]


def _num(v, lo: float, hi: float) -> Optional[float]:
    if isinstance(v, bool) or not isinstance(v, (int, float)) or not lo <= v <= hi:
        return None
    return float(v)


def _text(v) -> Optional[str]:
    s = str(v).strip() if v is not None else ""
    return s or None


def normalize(v: dict, now: datetime) -> tuple[Optional[dict], str]:
    """一艘船 → 一列；不收的回 (None, 原因)。缺值一律 None，不補 0。"""
    pos, st = v.get("position") or {}, v.get("static") or {}
    mmsi = str(v.get("mmsi") or "")
    # 船舶的 MMSI 是 9 碼且首位 2–7；岸台（00）、助航設備（99）、救生設備（97）不是船
    if len(mmsi) != 9 or not mmsi.isdigit() or mmsi[0] not in "234567":
        return None, "not_vessel"
    lat, lon = _num(pos.get("lat"), -90, 90), _num(pos.get("lon"), -180, 180)
    if lat is None or lon is None:
        return None, "no_coord"
    try:
        ts = datetime.fromisoformat(str(pos.get("ts")).replace("Z", "+00:00"))
    except ValueError:
        return None, "bad_time"
    if ts.tzinfo is None:
        return None, "bad_time"
    if not now - MAX_AGE <= ts <= now + MAX_FUTURE:
        return None, "out_of_window"
    # AIS 的「無資料」代碼：對地速度 102.3、航向 360、船艏向 511；IMO 0 ＝沒填
    imo = st.get("imo")
    return {
        "mmsi": mmsi,
        "ship_name": _text(st.get("name")),
        "ship_type": int(t) if (t := _num(st.get("type"), 1, 99)) is not None else None,
        "imo": str(imo) if imo else None,
        "call_sign": _text(st.get("callsign")),
        "destination": _text(st.get("dest")),
        "length_m": _num(st.get("length"), 1, 500),
        "nav_status": int(n) if (n := _num(pos.get("nav_status"), 0, 15)) is not None else None,
        "speed_knots": _num(pos.get("sog"), 0, 102.2),
        "course_deg": _num(pos.get("cog"), 0, 359.99),
        "heading_deg": _num(pos.get("heading"), 0, 359.99),
        "plausibility": _text(pos.get("plausibility")),
        "source_id": _text(pos.get("license")),
        "observed_at": ts.astimezone(timezone.utc).isoformat(),
        "latitude": lat,
        "longitude": lon,
    }, "ok"


class PelyrVesselsCollector(BaseCollector):
    name = "pelyr_vessels"
    interval_minutes = config.PELYR_VESSELS_INTERVAL
    # 重試也算在 MAX_CALLS 內：最壞每次嘗試 = 等 max(間隔, Retry-After 上限) + 一次請求逾時
    COLLECT_TIMEOUT = int(config.PELYR_VESSELS_MAX_CALLS
                          * (max(MIN_CALL_GAP_SEC, RETRY_AFTER_CAP_SEC) + config.REQUEST_TIMEOUT)) + 120

    def __init__(self, sleep: Callable[[float], None] = time.sleep):
        super().__init__()
        self._sleep = sleep
        self._last_call: Optional[float] = None
        self._session = requests.Session()
        self._session.headers.update({
            "User-Agent": "GIS-DataCollectors/1.0 (pelyr-vessels)",
            "Authorization": f"Bearer {config.PELYR_API_KEY}",
        })

    def require_db_write(self) -> bool:
        return True

    def _wait_gap(self, extra: float = 0.0) -> None:
        """距上次呼叫至少 MIN_CALL_GAP_SEC；extra（Retry-After）只會讓等待更長，不會更短。"""
        wait = extra
        if self._last_call is not None:
            wait = max(wait, MIN_CALL_GAP_SEC - (time.monotonic() - self._last_call))
        if wait > 0:
            self._sleep(wait)

    @staticmethod
    def _retryable(exc: Exception) -> bool:
        if isinstance(exc, (requests.ConnectionError, requests.Timeout)):
            return True
        resp = getattr(exc, "response", None)
        code = getattr(resp, "status_code", None)
        return isinstance(exc, requests.HTTPError) and isinstance(code, int) and (code == 429 or 500 <= code < 600)

    def _fetch(self, box: tuple, max_attempts: int = 1 + MAX_RETRIES) -> dict:
        """打一格；暫時性失敗在 max_attempts 內重試。d["_attempts"] 是實際打了幾次（全算額度）。
        重試用盡仍失敗就 raise（整輪不寫，與原行為一致）。格式不對不重試。"""
        extra = 0.0
        for attempt in range(1, max(1, max_attempts) + 1):
            self._wait_gap(extra)
            extra = 0.0
            self._last_call = time.monotonic()
            try:
                r = self._session.get(API_URL, params={"bbox": ",".join(f"{x:g}" for x in box), "max": PAGE_MAX},
                                      timeout=config.REQUEST_TIMEOUT)
                r.raise_for_status()
            except requests.RequestException as e:
                if attempt >= max_attempts or not self._retryable(e):
                    raise
                ra = getattr(getattr(e, "response", None), "headers", None)
                try:
                    extra = min(max(float(ra.get("Retry-After")), 0.0), RETRY_AFTER_CAP_SEC) if ra else 0.0
                except (TypeError, ValueError):
                    extra = 0.0
                print(f"[{self.name}] ⚠ {list(box)} 第 {attempt} 次失敗（{type(e).__name__}），重試")
                continue
            d = r.json()
            if not isinstance(d, dict) or not isinstance(d.get("vessels"), list) or not isinstance(d.get("truncated"), bool):
                raise RuntimeError("Pelyr 回應格式不對：缺 vessels 或 truncated")
            d["_attempts"] = attempt
            return d
        raise AssertionError("unreachable")

    def collect(self, now: Optional[datetime] = None) -> dict:
        if not config.PELYR_API_KEY:
            raise RuntimeError("PELYR_API_KEY 未設定")
        queue, calls, raw, incomplete = list(SEED_BOXES), 0, 0, []
        rows: dict[str, dict] = {}
        skipped: dict[str, int] = {}
        while queue:
            box = queue.pop(0)
            # 額度內還要留給佇列裡每格各 1 次；重試只用剩下的
            d = self._fetch(box, max_attempts=max(1, min(1 + MAX_RETRIES,
                                                         config.PELYR_VESSELS_MAX_CALLS - calls - len(queue))))
            calls += d["_attempts"]
            raw += len(d["vessels"])
            ref = now or datetime.now(timezone.utc)
            for v in d["vessels"]:
                row, why = normalize(v, ref)
                if row is None:
                    skipped[why] = skipped.get(why, 0) + 1
                elif row["mmsi"] not in rows or rows[row["mmsi"]]["observed_at"] < row["observed_at"]:
                    rows[row["mmsi"]] = row
            if d["truncated"]:
                if calls + len(queue) + 2 <= config.PELYR_VESSELS_MAX_CALLS:
                    queue += split_box(box)
                else:
                    incomplete.append(list(box))
        if not rows:
            raise RuntimeError(f"Pelyr 全部格子都沒有可用船位（原始 {raw} 筆，略過 {skipped}）")
        if incomplete:
            print(f"[{self.name}] ⚠ {len(incomplete)} 格超過 {PAGE_MAX} 艘且呼叫次數用完，這幾格不完整：{incomplete}")
        return {
            "vessel_count": len(rows), "raw_count": raw, "calls": calls, "skipped": skipped,
            "truncated_boxes": incomplete,
            "_upstream_max_at": max(r["observed_at"] for r in rows.values()),
            "data": list(rows.values()),
        }

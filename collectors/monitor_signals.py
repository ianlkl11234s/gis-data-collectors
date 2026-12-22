"""監看模式公開訊號 → R2 `live/tw/monitor_signals/latest.json`（不寫 Supabase）。

一檔五段：transit（台鐵、高鐵、四捷運、船班通阻）、blood（血液庫存）、outage（台電計畫停電）、
cable（海纜障礙）、fraud（165 詐騙）。各段頻率不同、各自成敗：某段失敗時保留上次內容與
原本的 retrieved_at，並記 error；前端看 retrieved_at 判斷「無法判斷」，不可當成沒事。

歷史：outage、fraud 每日一筆，隨檔保留 60 天供「跟平常比」；永久正本是本機 JSON → S3 archives。
重啟後從 R2 讀回上次的檔接續；讀不到 R2 就 raise，避免把累積的歷史蓋掉。
"""
from __future__ import annotations

import time
from datetime import datetime, timedelta

import requests

import config
from collectors.base import BaseCollector, TAIPEI_TZ
from storage.r2 import get_r2_storage
from utils import monitor_signals as M
from utils.auth import TDXAuth
from utils.tdx_session import TDXSession

R2_KEY = "live/tw/monitor_signals/latest.json"
R2_CACHE_CONTROL = "public, max-age=300"
FRAUD = "https://165dashboard.tw/CIB_DWS_API/api/Dashboard/"
URLS = {
    "blood": "https://www.blood.org.tw/",
    "outage": "https://service.taipower.com.tw/data/opendata/apply/file/d077004/001.zip",
    "cable": "https://moda.gov.tw/major-policies/subseacable/fault/1749",
}
EVERY_MIN = {"transit": 10, "blood": 60, "outage": 360, "cable": 360, "fraud": 180}
STALE_FACTOR = 6  # 連續這麼多輪沒成功就讓收集器報錯


class MonitorSignalsCollector(BaseCollector):
    name = "monitor_signals"
    interval_minutes = config.MONITOR_SIGNALS_INTERVAL
    heartbeat_without_writer = True  # 不寫 DB

    def __init__(self):
        super().__init__()
        self._session = requests.Session()
        self._session.headers.update({"User-Agent": "GIS-DataCollectors/1.0 (monitor-signals)"})
        self._tdx = TDXSession()
        self._auth = TDXAuth(session=self._tdx)
        self._r2 = get_r2_storage()
        self._sections: dict | None = None

    def _get(self, url: str) -> requests.Response:
        r = self._session.get(url, timeout=config.REQUEST_TIMEOUT)
        r.raise_for_status()
        return r

    # ── 各段：回傳要存的內容 ──
    def _transit(self, now, _old):
        root = config.TDX_API_BASE.split("/api/basic")[0] + "/api/basic"
        out = {}
        for key, (label, path) in M.TRANSIT.items():
            try:
                for wait in (1.5, 5):  # 連著打會被 TDX 擋（2026-12-22 實測），隔開並重試一次
                    time.sleep(wait)
                    r = self._tdx.get(root + path, headers=self._auth.get_auth_header(), params={"$format": "JSON"},
                                      timeout=config.REQUEST_TIMEOUT)
                    if r.ok:
                        break
                r.raise_for_status()
                out[key] = {"label": label, "alerts": M.parse_transit(r.json(), now)}
            except (requests.RequestException, ValueError, KeyError, TypeError) as e:
                out[key] = {"label": label, "alerts": None, "error": type(e).__name__}  # null＝沒讀到
        if all(v["alerts"] is None for v in out.values()):
            raise RuntimeError("all transit alerts unreadable")
        return {"systems": out}

    def _blood(self, _now, _old):
        r = self._get(URLS["blood"])
        r.encoding = "utf-8"
        return M.parse_blood(r.text)

    def _outage(self, now, old):
        d = M.parse_outages(self._get(URLS["outage"]).content, now.strftime("%Y-%m-%d"))
        today = d["days"][0]
        return {**d, "history": M.merge_history(old.get("history"), {"day": today["day"], "jobs": today["jobs"]})}

    def _cable(self, _now, _old):
        r = self._get(URLS["cable"])
        r.encoding = "utf-8"
        return M.parse_cables(r.text)

    def _fraud(self, _now, old):
        d = M.parse_fraud(self._get(FRAUD + "GetDailyFraudMethodRanking").json(), self._get(FRAUD + "GetDailyCityFraudData").json())
        row = {k: d[k] for k in ("day", "cases", "loss_wan")}
        return {**d, "history": M.merge_history(old.get("history"), row)}

    def collect(self) -> dict:
        now = datetime.now(TAIPEI_TZ).replace(microsecond=0)
        if self._sections is None:
            saved = self._r2.get_json(R2_KEY) if self._r2 is not None else None
            self._sections = (saved or {}).get("sections", {})
        fresh, errors = [], {}
        for key, every in EVERY_MIN.items():
            old = self._sections.get(key, {})
            last = old.get("retrieved_at")
            # 提早一分鐘算到期，避免排程誤差讓它晚一輪
            if last and now - datetime.fromisoformat(last) < timedelta(minutes=every - 1):
                continue
            try:
                body = getattr(self, f"_{key}")(now, old)
            except (requests.RequestException, ValueError, KeyError, TypeError, AttributeError, RuntimeError) as e:
                # 只記類型與簡短訊息，不寫整串 URL
                errors[key] = f"{type(e).__name__}: {'' if isinstance(e, requests.RequestException) else str(e)[:80]}"
                self._sections[key] = {**old, "error": errors[key]}
                continue
            self._sections[key] = {**body, "retrieved_at": now.isoformat()}
            fresh.append({"section": key, **self._sections[key]})
            time.sleep(0.2)
        if self._r2 is not None and (fresh or errors):
            self._r2.put_json(R2_KEY, {"generated_at": now.isoformat(), "sections": self._sections}, R2_CACHE_CONTROL)
        stale = [k for k, every in EVERY_MIN.items() if k in errors and (
            not self._sections[k].get("retrieved_at")
            or now - datetime.fromisoformat(self._sections[k]["retrieved_at"]) > timedelta(minutes=every * STALE_FACTOR))]
        result = {"data": fresh, "refreshed": [f["section"] for f in fresh], "section_errors": errors, "r2_enabled": self._r2 is not None}
        if stale:  # 先存檔再報錯，不讓一段壞掉弄丟其他段的正本
            result["_collector_error"] = "monitor_signals stale: " + ", ".join(f"{k} ({errors[k]})" for k in stale)
        return result

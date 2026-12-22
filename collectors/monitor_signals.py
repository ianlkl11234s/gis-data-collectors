"""監看模式公開訊號 → R2 `live/tw/monitor_signals/latest.json`（不寫 Supabase）。

每段一個主題：transit（台鐵、高鐵、四捷運、船班通阻）、tsa（松山機場）、blood（血液庫存）、
outage（台電計畫停電）、fuel（油價）、lng（天然氣進口）、cable（海纜障礙）、
fraud（165 詐騙）、talk（大家在關心什麼，測試中）、gps（GPS 干擾）。各段頻率不同、各自成敗：某段失敗時保留上次內容與
原本的 retrieved_at，並記 error；前端看 retrieved_at 判斷「無法判斷」，不可當成沒事。

歷史：outage、fraud、fuel、gps 每日一筆，隨檔保留 60 天供「跟平常比」；永久正本是本機 JSON → S3 archives。
重啟後從 R2 讀回上次的檔接續；讀不到 R2 就 raise，避免把累積的歷史蓋掉。
"""
from __future__ import annotations

import gzip
import time
from datetime import datetime, timedelta

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

import config
from collectors.base import BaseCollector, TAIPEI_TZ
from storage.r2 import get_r2_storage
from utils import monitor_signals as M
from utils.auth import TDXAuth
from utils.taiwan_h3_r4 import TAIWAN_H3_R4
from utils.tdx_session import TDXSession

R2_KEY = "live/tw/monitor_signals/latest.json"
R2_CACHE_CONTROL = "public, max-age=300"
FRAUD = "https://165dashboard.tw/CIB_DWS_API/api/Dashboard/"
URLS = {
    "blood": "https://www.blood.org.tw/",
    "outage": "https://service.taipower.com.tw/data/opendata/apply/file/d077004/001.zip",
    "cable": "https://moda.gov.tw/major-policies/subseacable/fault/1749",
    "fuel": "https://vipmbr.cpc.com.tw/CPCSTN/ListPriceWebService.asmx/getCPCMainProdListPrice",
    "lng": "https://www.moeaea.gov.tw/ECW/populace/opendata/wHandOpenData_File.ashx?set_id=239",
    "cofacts": "https://api.cofacts.tw/graphql",
}
WIKI = "https://wikimedia.org/api/rest_v1/metrics/pageviews/top-per-country/TW/all-access/"
GPS = "https://gpsjam.org/data/{}-h3_4.csv"
EVERY_MIN = {"transit": 10, "tsa": 10, "blood": 60, "outage": 360, "cable": 360, "fraud": 180,
             "fuel": 360, "lng": 1440, "talk": 60, "gps": 720}
GPS_BACKFILL = 14
GPS_MAX_AGE_DAYS = 4  # 平常晚一到兩天公布
STALE_FACTOR = 6  # 連續這麼多輪沒成功就讓收集器報錯


class MonitorSignalsCollector(BaseCollector):
    name = "monitor_signals"
    interval_minutes = config.MONITOR_SIGNALS_INTERVAL
    heartbeat_without_writer = True  # 不寫 DB

    def __init__(self):
        super().__init__()
        self._session = requests.Session()
        self._session.headers.update({"User-Agent": "GIS-DataCollectors/1.0 (monitor-signals)"})
        # 逾時、429、5xx 最多再試 2 次（約隔 2、4 秒）；Cofacts 查詢是唯讀 POST，也可重試
        self._session.mount("https://", HTTPAdapter(max_retries=Retry(
            total=2, backoff_factor=2, status_forcelist=(429, 500, 502, 503, 504), allowed_methods=("GET", "POST"),
            respect_retry_after_header=False, raise_on_status=False)))
        self._tdx = TDXSession()
        self._auth = TDXAuth(session=self._tdx)
        self._r2 = get_r2_storage()
        self._sections: dict | None = None

    def _get(self, url: str) -> requests.Response:
        r = self._session.get(url, timeout=config.REQUEST_TIMEOUT)
        r.raise_for_status()
        return r

    def _tdx_json(self, path: str):
        root = config.TDX_API_BASE.split("/api/basic")[0] + "/api/basic"
        for wait in (1.5, 5):  # 連著打會被 TDX 擋（2026-12-22 實測），隔開並重試一次
            time.sleep(wait)
            r = self._tdx.get(root + path, headers=self._auth.get_auth_header(), params={"$format": "JSON"},
                              timeout=config.REQUEST_TIMEOUT)
            if r.ok:
                break
        r.raise_for_status()
        return r.json()

    # ── 各段：回傳要存的內容 ──
    def _transit(self, now, _old):
        out = {}
        for key, (label, path) in M.TRANSIT.items():
            try:
                out[key] = {"label": label, "alerts": M.parse_transit(self._tdx_json(path), now)}
            except Exception as e:  # noqa: BLE001  單一系統壞掉不影響其他系統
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

    def _tsa(self, now, _old):
        return M.parse_songshan(self._tdx_json("/v2/Air/FIDS/Airport/TSA"), now)

    def _fuel(self, _now, old):
        d = M.parse_fuel(self._get(URLS["fuel"]).content.decode("utf-8"))
        return {**d, "history": M.merge_history(old.get("history"), {"day": d["day"], **d["prices"]})}

    def _lng(self, _now, _old):
        return M.parse_lng(self._get(URLS["lng"]).content.decode("utf-8-sig"))

    def _talk(self, now, _old):
        """兩個來源各自成敗；都讀不到才算失敗。維基的台灣排行約兩天後才公布。

        不收 Google 熱搜：2026-12-22 實測含點名真人的未查證傳聞，不適合照登。
        """
        def cofacts():
            r = self._session.post(URLS["cofacts"], json={"query": M.COFACTS_QUERY}, timeout=config.REQUEST_TIMEOUT)
            r.raise_for_status()
            return M.parse_cofacts(r.json())
        jobs = {
            "wiki": lambda: M.parse_wiki(self._get(WIKI + (now - timedelta(days=2)).strftime("%Y/%m/%d")).json()),
            "rumors": cofacts,
        }
        out = {}
        for key, load in jobs.items():
            try:
                out[key] = load()
            except Exception:  # noqa: BLE001
                out[key] = None  # null＝沒讀到
        if all(v is None for v in out.values()):
            raise RuntimeError("no talk source readable")
        return out

    def _gps(self, now, old):
        """日檔約隔天公布。首次往回補 14 天，之後每輪只抓缺的日子。"""
        history = old.get("history") or []
        have = {r["day"] for r in history}
        for back in range(1, GPS_BACKFILL + 1):
            day = (now - timedelta(days=back)).strftime("%Y-%m-%d")
            if day in have:
                continue
            r = self._session.get(GPS.format(day), timeout=config.REQUEST_TIMEOUT)
            if r.status_code == 404:  # 還沒公布，或那天本來就沒有
                continue
            r.raise_for_status()
            raw = gzip.decompress(r.content) if r.content[:2] == b"\x1f\x8b" else r.content
            history = M.merge_history(history, {"day": day, **M.parse_gps(raw.decode("utf-8"), TAIWAN_H3_R4)})
            time.sleep(1)
        # 上游停止發布時會一直 404：舊歷史不能讓這段看起來還是新的
        if not history or history[-1]["day"] < (now - timedelta(days=GPS_MAX_AGE_DAYS)).strftime("%Y-%m-%d"):
            raise RuntimeError(f"no recent gps day (newest {history[-1]['day'] if history else None})")
        return {**history[-1], "history": history}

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
            except Exception as e:  # noqa: BLE001  來源改版會丟各種錯（BadZipFile、IndexError…），一段壞掉不可拖垮其他段
                # 只記類型與簡短訊息，不寫整串 URL
                errors[key] = f"{type(e).__name__}: {'' if isinstance(e, requests.RequestException) else str(e)[:80]}"
                self._sections[key] = {**old, "error": errors[key]}
                continue
            self._sections[key] = {**body, "retrieved_at": now.isoformat()}
            fresh.append({"section": key, **self._sections[key]})
            time.sleep(0.2)
        r2_error = None
        if self._r2 is not None and (fresh or errors):
            try:
                self._r2.put_json(R2_KEY, {"generated_at": now.isoformat(), "sections": self._sections}, R2_CACHE_CONTROL)
            except Exception as e:  # noqa: BLE001  不在這裡中斷：這輪資料還要存本機正本；內容留在記憶體，下一輪一起補發
                r2_error = type(e).__name__
        stale = [k for k, every in EVERY_MIN.items() if k in errors and (
            not self._sections[k].get("retrieved_at")
            or now - datetime.fromisoformat(self._sections[k]["retrieved_at"]) > timedelta(minutes=every * STALE_FACTOR))]
        result = {"data": fresh, "refreshed": [f["section"] for f in fresh], "section_errors": errors, "r2_enabled": self._r2 is not None}
        if stale:  # 先存檔再報錯，不讓一段壞掉弄丟其他段的正本
            result["_collector_error"] = "monitor_signals stale: " + ", ".join(f"{k} ({errors[k]})" for k in stale)
        if r2_error:
            result["_collector_error"] = f"monitor_signals R2 publish failed: {r2_error}"
        return result

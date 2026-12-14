"""
LASS AirBox 微型感測器資料收集器

LASS (Location Aware Sensing System) 是中研院主導的 PM2.5 微型感測開源社群，
與訊舟 AirBox 合作，每 ~5 分鐘更新 ~500 個活躍感測點（校園、社區、公共場所），
資料開放、免 API key。

端點: https://pm25.lass-net.org/data/last-all-airbox.json

欄位:
    s_d0  PM2.5 (μg/m³)
    s_d1  PM10
    s_d2  PM1.0
    s_t0  溫度
    s_h0  濕度
    gps_lat/gps_lon
    device_id
    SiteName / name
    area  (縣市英文名)

寫入: live.micro_sensor_readings，source='lass_airbox'

擴充：環境部微型感測物聯網 (10k+ 點) 原走 Civil IoT SensorThings API，
目前端點 sta.ci.taiwan.gov.tw 無法從公網連線；待確認後可加入 fetch_moenv_iot()
走同一 source='moenv_iot' 寫入同一張表。

上游凍結守門（COL-MICRO-1）：LASS 自 2026-09-01 16:25 UTC 起整份 last-all-*.json 停在同一版
（HTTP 仍回 200、Last-Modified 不變），collector 每 5 分鐘把同一批舊讀值當新的一輪寫進 DB，
前端 RPC 以 collected_at 取最近 15 分鐘，三個月前的讀值被當成即時顯示。
現在整份資料最新的 timestamp 比現在舊超過 AIR_QUALITY_MICROSENSORS_MAX_AGE_MIN 分鐘就不寫 DB
（data 回空陣列），結果帶 upstream_stale 與 _upstream_max_at：執行收據記下上游時間，
停更告警（tasks/staleness_watch）因為不再有寫入而照常發出。
判斷只看本輪抓到的資料與現在時間，不靠記憶體狀態（重啟後不會先寫一批舊資料）。
"""

from datetime import datetime, timezone, timedelta
from typing import Optional

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

import config
from collectors.base import BaseCollector
from storage.run_receipt import max_upstream

TAIPEI_TZ = timezone(timedelta(hours=8))

LASS_URL = "https://pm25.lass-net.org/data/last-all-airbox.json"


def _flt(v) -> Optional[float]:
    try:
        return float(v) if v not in (None, "", "N/A", "-") else None
    except (TypeError, ValueError):
        return None


class AirQualityMicroSensorCollector(BaseCollector):
    """LASS AirBox 微型感測器資料收集器"""

    name = "air_quality_microsensors"
    interval_minutes = config.AIR_QUALITY_MICROSENSORS_INTERVAL

    def __init__(self):
        super().__init__()
        self.outlier_pm25 = config.AIR_QUALITY_MICROSENSORS_PM25_OUTLIER
        self.max_age_min = config.AIR_QUALITY_MICROSENSORS_MAX_AGE_MIN
        self._session = requests.Session()
        self._session.headers.update({
            "User-Agent": "GIS-DataCollectors/1.0 (air-quality-microsensors)",
        })
        # 暫時性錯誤（連線／讀取逾時、429／5xx）有限次退避重試；最後仍失敗時
        # raise_for_status 照常丟例外，本輪標失敗。子類別（taichung_microsensors）沿用。
        adapter = HTTPAdapter(max_retries=Retry(
            total=2, connect=2, read=2, backoff_factor=1.0,
            status_forcelist=(429, 500, 502, 503, 504),
            allowed_methods=frozenset(("GET",)),
            respect_retry_after_header=False,  # 不讓上游 Retry-After 把單輪睡太久
            raise_on_status=False,
        ))
        self._session.mount("https://", adapter)
        self._session.mount("http://", adapter)

    def _fetch_lass(self) -> list[dict]:
        resp = self._session.get(LASS_URL, timeout=config.REQUEST_TIMEOUT)
        resp.raise_for_status()
        data = resp.json()
        feeds = data.get("feeds") if isinstance(data, dict) else data
        if not isinstance(feeds, list):
            raise RuntimeError(f"LASS 回傳格式異常: {type(data).__name__}")
        return feeds

    def _normalize(self, rec: dict) -> Optional[dict]:
        lat = _flt(rec.get("gps_lat"))
        lon = _flt(rec.get("gps_lon"))
        # 台灣 bbox 粗過濾
        if lat is None or lon is None:
            return None
        if not (21.5 <= lat <= 26.5 and 119.0 <= lon <= 122.5):
            return None

        pm25 = _flt(rec.get("s_d0"))
        if pm25 is not None and pm25 > self.outlier_pm25:
            return None  # 離群點剔除

        return {
            "device_id": rec.get("device_id"),
            "source": "lass_airbox",
            "site_name": rec.get("SiteName") or rec.get("name"),
            "area": rec.get("area"),
            "app": rec.get("app"),
            "latitude": lat,
            "longitude": lon,
            "pm25": pm25,
            "pm10": _flt(rec.get("s_d1")),
            "pm1": _flt(rec.get("s_d2")),
            "temperature": _flt(rec.get("s_t0")),
            "humidity": _flt(rec.get("s_h0")),
            "observed_at": rec.get("timestamp"),
        }

    def collect(self, now: Optional[datetime] = None) -> dict:
        fetch_time = now or datetime.now(TAIPEI_TZ)
        raw = self._fetch_lass()

        records: list[dict] = []
        for r in raw:
            n = self._normalize(r)
            if n is not None and n.get("device_id"):
                records.append(n)

        guard = self._freshness_guard(records, len(raw), fetch_time)
        if guard is not None:
            return guard

        pm25_vals = [r["pm25"] for r in records if r["pm25"] is not None]
        area_stats: dict[str, int] = {}
        for r in records:
            a = r.get("area") or "-"
            area_stats[a] = area_stats.get(a, 0) + 1

        print(f"[{self.name}]   ✓ {len(records)} 點 (raw {len(raw)})")
        if pm25_vals:
            print(f"[{self.name}]     PM25 min={min(pm25_vals):.1f} "
                  f"max={max(pm25_vals):.1f}")

        result = {
            "fetch_time": fetch_time.isoformat(),
            "total_sensors": len(records),
            "raw_count": len(raw),
            "by_area": {a: n for a, n in sorted(area_stats.items(), key=lambda x: -x[1])[:8]},
            "upstream_stale": False,
            "data": records,
        }
        newest = max_upstream((r["observed_at"] for r in records), now=fetch_time)
        if newest is not None:
            result["_upstream_max_at"] = newest.isoformat()
        return result

    def _freshness_guard(self, records: list[dict], raw_count: int, now: datetime) -> Optional[dict]:
        """上游凍結或時間欄壞掉時回傳不寫 DB 的結果；正常回 None。"""
        if not records:
            return None  # 0 點照舊（寫 0 筆＋成功心跳）
        newest = max_upstream((r.get("observed_at") for r in records), now=now)
        base = {
            "fetch_time": now.isoformat(),
            "total_sensors": 0,
            "raw_count": raw_count,
            "data": [],
        }
        if newest is None:
            print(f"[{self.name}]   ✗ {len(records)} 點的 timestamp 都無法解析")
            return {**base, "_parse": False,
                    "_collector_error": f"{self.name}: timestamp 無法解析（{len(records)} 點）"}
        age_min = (now - newest).total_seconds() / 60
        if age_min <= self.max_age_min:
            return None
        print(f"[{self.name}]   ⏸ 上游凍結：最新觀測 {newest.isoformat()}，"
              f"已 {age_min / 60:.1f} 小時沒前進（門檻 {self.max_age_min} 分），本輪不寫 DB")
        return {**base, "upstream_stale": True, "upstream_age_min": round(age_min),
                "_upstream_max_at": newest.isoformat()}

"""
民生公共物聯網 環境部 PM2.5 微型感測器收集器（約 1.1 萬個感測器）

端點: https://sta.colife.org.tw/STA_AirQuality_EPAIoT/v1.0/Datastreams（SensorThings API，免金鑰）
每輪約 11 頁（$top=1000），每個 Datastream 帶 Thing（縣市、鄉鎮、座標）與最新一筆 Observation。

寫入: live.micro_sensor_current（gis-platform mig 594），source='colife_epa'，主鍵 (source, device_id)，
只留每個感測器的最新值；歷史在 S3 colife_pm25/archives/（BaseCollector 本地 JSON → 每日歸檔）。

欄位:
    device_id    Thing.properties.stationID（環境部測站編號）
    device_name  Thing.properties.deviceName；臺中市微型感測的 Device 代碼就是這一欄（2026-12-22 實測
                 1,142 筆中 1,137 筆完全相同），去重在 DB 讀取函式做（臺中有新值時以臺中為準）
    observed_at  Observations.phenomenonTime（必須帶時區）
    pm25         Observations.result（缺值 NULL，不補 0）

不寫的列：沒有座標、沒有觀測、時間解析不出、PM2.5 為負或超過上限、觀測時間超過 7 天前
（DB 清理門檻，寫了也只是當天刪、下一輪又插回）或落在未來。

分頁：只跟隨同主機 https 的 @iot.nextLink；任一頁失敗或超過頁數上限，整輪失敗、不寫半套。
上游凍結守門沿用 AirQualityMicroSensorCollector（整批最新時間太舊就不寫 DB、標 upstream_stale）。
"""

from datetime import datetime, timedelta
from typing import Optional
from urllib.parse import urlsplit

import config
from collectors.air_quality_microsensors import AirQualityMicroSensorCollector, TAIPEI_TZ, _flt
from storage.run_receipt import max_upstream

COLIFE_URL = "https://sta.colife.org.tw/STA_AirQuality_EPAIoT/v1.0/Datastreams"
COLIFE_PARAMS = {
    "$filter": "name eq 'PM2.5'",
    "$select": "id,Thing,Observations",
    "$expand": ("Thing($select=properties,Locations;$expand=Locations($select=location)),"
                "Observations($select=phenomenonTime,result;$orderby=phenomenonTime desc;$top=1)"),
    "$top": "1000",
}
SOURCE = "colife_epa"
KEEP = timedelta(days=7)          # 與 gis-platform mig 594 的清理天數相同
FUTURE = timedelta(minutes=10)    # 感測器時鐘誤差容忍；超過就不寫（否則永遠排在最新）


def _aware(value) -> Optional[datetime]:
    """帶時區的 ISO 時間；沒有時區或解析不出回 None（不猜時區）。"""
    try:
        dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None
    return dt if dt.tzinfo is not None else None


class ColifePm25Collector(AirQualityMicroSensorCollector):
    """環境部 PM2.5 微型感測器（只換抓取與欄位對應；守門與 HTTP 重試沿用父類別）"""

    name = "colife_pm25"
    interval_minutes = config.COLIFE_PM25_INTERVAL

    def __init__(self):
        super().__init__()
        self.outlier_pm25 = config.COLIFE_PM25_OUTLIER
        self.max_age_min = config.COLIFE_PM25_MAX_AGE_MIN
        self.max_pages = config.COLIFE_PM25_MAX_PAGES
        self._session.headers.update({"User-Agent": "GIS-DataCollectors/1.0 (colife-pm25)"})

    def _iter_pages(self):
        """逐頁回傳 value 清單；不把原始回應整批留在記憶體。"""
        url, params = COLIFE_URL, COLIFE_PARAMS
        host = urlsplit(COLIFE_URL).netloc
        for _ in range(self.max_pages):
            resp = self._session.get(url, params=params, timeout=config.REQUEST_TIMEOUT)
            resp.raise_for_status()
            data = resp.json()
            rows = data.get("value") if isinstance(data, dict) else None
            if not isinstance(rows, list):
                raise RuntimeError("colife 回傳格式異常：沒有 value 陣列")
            yield rows
            url, params = data.get("@iot.nextLink"), None  # nextLink 已含查詢參數
            if not url:
                return
            parts = urlsplit(url)
            if parts.scheme != "https" or parts.netloc != host:
                raise RuntimeError("colife nextLink 不是同主機 https，本輪中止")
        raise RuntimeError(f"colife 分頁超過上限 {self.max_pages} 頁，本輪中止（不寫半套）")

    def _parse(self, item: dict, now: datetime) -> tuple[Optional[dict], Optional[str]]:
        """回 (record, None) 或 (None, 略過原因)。"""
        thing = item.get("Thing") or {}
        props = thing.get("properties") or {}
        device_id = str(props.get("stationID") or "").strip()
        if not device_id:
            return None, "no_id"
        try:
            lon, lat = thing["Locations"][0]["location"]["coordinates"][:2]
        except (KeyError, IndexError, TypeError, ValueError):
            return None, "no_coord"
        lon, lat = _flt(lon), _flt(lat)
        # 台灣含金馬澎的寬鬆外框，擋 (0,0)、經緯顛倒
        if lon is None or lat is None or not (118.0 <= lon <= 122.5 and 21.5 <= lat <= 26.5):
            return None, "no_coord"
        obs = (item.get("Observations") or [None])[0]
        if not obs:
            return None, "no_observation"
        observed = _aware(obs.get("phenomenonTime"))
        if observed is None:
            return None, "bad_time"
        if observed < now - KEEP:
            return None, "older_than_7d"
        if observed > now + FUTURE:
            return None, "future_time"
        pm25 = _flt(obs.get("result"))
        if pm25 is not None and not (0 <= pm25 <= self.outlier_pm25):  # NaN 也會被擋
            return None, "pm25_out_of_range"
        city = str(props.get("city") or "").strip()
        area = city + str(props.get("township") or "").strip()
        return {
            "device_id": device_id,
            "source": SOURCE,
            "site_name": str(props.get("area") or "").strip() or None,  # 佈建區域（例：觀音工業區）
            "area": area or None,
            "city": city or None,
            "device_name": str(props.get("deviceName") or "").strip() or None,
            "latitude": lat,
            "longitude": lon,
            "pm25": pm25,
            "observed_at": observed.isoformat(),
        }, None

    def collect(self, now: Optional[datetime] = None) -> dict:
        fetch_time = now or datetime.now(TAIPEI_TZ)
        records: dict[str, dict] = {}
        skipped: dict[str, int] = {}
        raw_count = pages = 0
        for rows in self._iter_pages():
            pages += 1
            raw_count += len(rows)
            for item in rows:
                rec, reason = self._parse(item, fetch_time)
                if rec is None:
                    skipped[reason] = skipped.get(reason, 0) + 1
                    continue
                prev = records.get(rec["device_id"])
                if prev is not None:
                    skipped["duplicate_id"] = skipped.get("duplicate_id", 0) + 1
                    if _aware(prev["observed_at"]) >= _aware(rec["observed_at"]):
                        continue
                records[rec["device_id"]] = rec

        data = list(records.values())
        if not data:
            # 一萬多個感測器全空一定是上游或解析壞了
            raise RuntimeError(f"colife 沒有任何可用的列（原始 {raw_count}，略過 {skipped}）")
        guard = self._freshness_guard(data, raw_count, fetch_time)
        if guard is not None:
            return guard

        cities = {r["city"] for r in data if r["city"]}
        print(f"[{self.name}]   ✓ {len(data)} 點 (raw {raw_count}，{pages} 頁，{len(cities)} 縣市) 略過 {skipped}")
        result = {
            "fetch_time": fetch_time.isoformat(),
            "total_sensors": len(data),
            "raw_count": raw_count,
            "city_count": len(cities),
            "skipped": skipped,
            "upstream_stale": False,
            "data": data,
        }
        newest = max_upstream((r["observed_at"] for r in data), now=fetch_time)
        if newest is not None:
            result["_upstream_max_at"] = newest.isoformat()
        return result

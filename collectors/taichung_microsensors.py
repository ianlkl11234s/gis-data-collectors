"""
⚠️ Taiwan IP required, runs on external VM（external/taichung_microsensors_vm/，2026-12-11 起；pulse-host 境外 IP 連線逾時）。
臺中市空氣品質微型感測器收集器

來源: 臺中市政府「臺中市空氣品質微型感測資料」（data.gov.tw 152428，政府資料開放授權條款第 1 版）
端點: https://newdatacenter.taichung.gov.tw/api/v1/no-auth/resource.download?rid=5a16b622-95ca-4e80-9d9f-e62a42962f4e
      免金鑰、JSON 陣列、約 1,160 點、上游每 10 分鐘更新（2026-11-30 實測 1,157 點，最新 Time 落後約 10 分鐘）

欄位（值全是字串）:
    Device / Id          裝置代碼（GR0218…，與 LASS 裝置 0 重疊）
    Town                 行政區（大雅區…）
    Landmark             設置地點描述
    CoordinateLatitude   緯度（小數 3 位）
    Coordinatelongitude  經度（注意 l 小寫）
    PM2.5 / Temp / Hum   PM2.5（μg/m³）／溫度／濕度
    Time                 觀測時間，無時區（2026-11-30T13:59:44）→ 台灣時間

沒有 PM10／PM1：寫 NULL，不填 0。沒有溫濕度元件的機器上游填 Temp=0／Hum=0，視為缺值（見 _normalize）。

寫入: live.micro_sensor_readings，source='taichung'（與 air_quality_microsensors 同表、同 writer transform）。
Time 在這裡就補上 +08:00 再交給 writer：naive 字串直接進 timestamptz 會依 DB session 時區解讀。

上游凍結守門：沿用 AirQualityMicroSensorCollector（COL-MICRO-1，data-collectors #238）——
整份資料最新的 Time 比現在舊超過 TAICHUNG_MICROSENSORS_MAX_AGE_MIN 分鐘就不寫 DB，
結果帶 upstream_stale 與 _upstream_max_at（執行收據記上游時間，前端用來顯示「來源停更」）。
"""

from datetime import datetime
from typing import Optional

import requests

import config
from collectors.air_quality_microsensors import AirQualityMicroSensorCollector, TAIPEI_TZ, _flt
from storage.run_receipt import to_aware

TAICHUNG_URL = ("https://newdatacenter.taichung.gov.tw/api/v1/no-auth/resource.download"
                "?rid=5a16b622-95ca-4e80-9d9f-e62a42962f4e")


def _taipei_iso(value) -> Optional[str]:
    """無時區的 Time 視為台灣時間，回帶 +08:00 的 ISO 字串；無法解析回 None。"""
    dt = to_aware(value)  # naive → TAIPEI_TZ
    return dt.astimezone(TAIPEI_TZ).isoformat() if dt is not None else None


class TaichungMicroSensorCollector(AirQualityMicroSensorCollector):
    """臺中市微型感測器（同表、同守門；只換抓取與欄位對應）"""

    name = "taichung_microsensors"
    interval_minutes = config.TAICHUNG_MICROSENSORS_INTERVAL

    def __init__(self):
        super().__init__()
        self.outlier_pm25 = config.TAICHUNG_MICROSENSORS_PM25_OUTLIER
        self.max_age_min = config.TAICHUNG_MICROSENSORS_MAX_AGE_MIN
        self._session.headers.update({
            "User-Agent": "GIS-DataCollectors/1.0 (taichung-microsensors)",
        })

    def _fetch_lass(self) -> list[dict]:
        """父類別 collect() 的抓取掛鉤（名稱沿用父類別）：抓臺中市 JSON 陣列。"""
        resp = self._session.get(TAICHUNG_URL, timeout=config.REQUEST_TIMEOUT)
        resp.raise_for_status()
        data = resp.json()
        if not isinstance(data, list):
            raise RuntimeError(f"臺中市微型感測回傳格式異常: {type(data).__name__}")
        return data

    def collect(self, now: Optional[datetime] = None) -> dict:
        result = super().collect(now=now)
        # 個別點 Time 解析不出來就不寫：writer 對缺 observed_at 的列會補收集時間，等於捏造觀測時間。
        # （整份都解析不出來時父類別守門已回報解析失敗、data 為空。）
        data = result.get("data") or []
        kept = [r for r in data if r.get("observed_at")]
        if len(kept) != len(data):
            print(f"[{self.name}]   略過 {len(data) - len(kept)} 點（Time 無法解析）")
            result["data"] = kept
            result["total_sensors"] = len(kept)
        return result

    def _normalize(self, rec: dict) -> Optional[dict]:
        lat = _flt(rec.get("CoordinateLatitude"))
        lon = _flt(rec.get("Coordinatelongitude") or rec.get("CoordinateLongitude"))
        if lat is None or lon is None:
            return None
        if not (21.5 <= lat <= 26.5 and 119.0 <= lon <= 122.5):
            return None

        pm25 = _flt(rec.get("PM2.5"))
        if pm25 is not None and pm25 > self.outlier_pm25:
            return None  # 離群點剔除

        temperature = _flt(rec.get("Temp"))
        humidity = _flt(rec.get("Hum"))
        # 沒有溫濕度元件的機器上游填 0（2026-11-30 實測 135 點 Hum=0，其中 30 點 Temp 也是 0）：
        # 相對濕度 0% 在臺中不可能 → 當缺值；Temp 0 只有在 Hum 也是 0 時才當缺值。
        if humidity == 0:
            humidity = None
            if temperature == 0:
                temperature = None

        town = (rec.get("Town") or "").strip()
        return {
            "device_id": rec.get("Device") or rec.get("Id"),
            "source": "taichung",
            "site_name": (rec.get("Landmark") or "").strip() or None,
            "area": f"臺中市{town}" if town else "臺中市",
            "app": None,
            "latitude": lat,
            "longitude": lon,
            "pm25": pm25,
            "pm10": None,   # 上游沒有 PM10／PM1
            "pm1": None,
            "temperature": temperature,
            "humidity": humidity,
            "observed_at": _taipei_iso(rec.get("Time")),
        }

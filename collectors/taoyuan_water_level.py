"""
桃園市政府自建水位站收集器（每 10 分鐘）

來源：桃園市政府水務局，data.gov.tw 178962（政府資料開放授權條款第 1 版，無金鑰，XML）
  - 148 站，含區域排水、滯洪池、埤塘；上游約每 5 分鐘更新，只給各站最新一筆，要回看只能自己存。
  - 2026-12-22 比對：76 站在 100 公尺內已有水利署 IoT 河川站（iot_wra），72 站沒有。

寫入：
  - live.taoyuan_water_stations（站點與警戒值，沒變不寫）
  - live.taoyuan_water_level   （時序，DO NOTHING；gis-platform mig 594）

口徑：
  - 水位是桃園自己的起算點；警戒值只能和本來源的水位比，不可拿去比 iot_wra 的數值（少數站兩邊不同）。
  - 警戒值上游填 0＝未設定 → NULL。水位 0 是上游回報值，照存。
  - 觀測時間無時區，視為台灣時間；停更的站時間不動，重複鍵不會寫入新列，也不可補成現在時間。
"""
from __future__ import annotations

import math
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta
from typing import Optional

import requests

import config
from collectors.base import BaseCollector, TAIPEI_TZ

URL = ("https://opendata.tycg.gov.tw/api/dataset/eade228b-9206-4497-9b8d-2ce88f5f3d22"
       "/resource/7fe24929-eedd-466c-89ae-6fc0b22b1467/download")


def _num(text: Optional[str]) -> Optional[float]:
    try:
        value = float(text)
    except (TypeError, ValueError):
        return None
    return value if math.isfinite(value) else None


def _alert(text: Optional[str]) -> Optional[float]:
    value = _num(text)
    return value if value and value > 0 else None


def parse(xml: bytes, now: datetime) -> tuple[list[dict], list[dict]]:
    """XML → (站點, 讀值)；純函式。整份讀不出任何一站＝格式異動，丟例外。"""
    stations: dict[str, dict] = {}
    readings: dict[tuple, dict] = {}
    for node in ET.fromstring(xml).iter("DATA"):
        r = {c.tag: (c.text or "").strip() for c in node}
        station_id = r.get("STATION_ID")
        lat, lng = _num(r.get("LAT")), _num(r.get("LON"))
        if not station_id or lat is None or lng is None or not (24.5 <= lat <= 25.3 and 120.8 <= lng <= 121.6):
            continue
        stations[station_id] = {
            "station_id": station_id, "name": r.get("STATION") or station_id, "town": r.get("TOWN") or None,
            "lat": lat, "lng": lng,
            "yellow_alert_m": _alert(r.get("YellowAlertLevel")), "red_alert_m": _alert(r.get("RedAlertLevel")),
            "updated_at": now.isoformat(),
        }
        try:
            observed = datetime.strptime(r.get("DATATIME", ""), "%Y-%m-%d %H:%M:%S").replace(tzinfo=TAIPEI_TZ)
        except ValueError:
            continue
        level = _num(r.get("WATERHEIGHT_M"))
        if level is None or observed > now + timedelta(hours=1):
            continue
        readings[(station_id, observed)] = {
            "observed_at": observed.isoformat(), "station_id": station_id, "water_level_m": level,
        }
    if not stations or not readings:
        raise ValueError("桃園水位站格式異動：沒有任何可用的站或讀值")
    return list(stations.values()), list(readings.values())


class TaoyuanWaterLevelCollector(BaseCollector):
    name = "taoyuan_water_level"
    interval_minutes = config.TAOYUAN_WATER_LEVEL_INTERVAL

    def __init__(self):
        super().__init__()
        self._session = requests.Session()
        self._session.headers.update({"User-Agent": "GIS-DataCollectors/1.0", "Accept": "text/xml"})

    def _fetch(self) -> bytes:
        for attempt in range(2):
            try:
                r = self._session.get(URL, timeout=30)
                r.raise_for_status()
                break
            except requests.RequestException:
                if attempt:
                    raise
        return r.content

    def collect(self) -> dict:
        stations, readings = parse(self._fetch(), datetime.now(TAIPEI_TZ))
        station_error = None
        if self.supabase_writer:
            try:
                self.supabase_writer._upsert_taoyuan_water_stations(stations)
            except Exception as e:
                station_error = f"站點寫入失敗：{type(e).__name__}"
                print(f"[{self.name}] {station_error}")
        print(f"   ✓ {len(stations)} 站、{len(readings)} 筆讀值")
        result = {"data": readings, "stations": stations, "count": len(readings)}
        if station_error:
            # 讀值照寫；writer 會把這輪記成失敗（不先記成功），BaseCollector.run 隨後也算失敗
            result["_collector_error"] = station_error
        return result

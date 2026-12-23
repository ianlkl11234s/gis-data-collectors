"""
台水停水公告收集器（每小時存一次）

來源：台灣自來水公司開放資料 https://web.water.gov.tw/wateroffapi/openData/export/json（無金鑰）
  - 上游只給目前公告中的案件，結束後就查不到，要回看只能自己存。
  - 只含台灣自來水公司；臺北市與新北部分地區由臺北自來水供水，未涵蓋。

寫入：
  - 本機／S3 archives：每小時的案件原文（永久正本）
  - live.water_outage_hourly：一列＝一個整點小時的彙總，DO NOTHING（gis-platform mig 593）

計算方式與網站監看模式 livelihoodItems.ts 的 waterItem 相同，兩邊要一起改：
  - 進行中＝開始時間 <= 現在 < 恢復時間，依案件編號去重（取最後一筆）
  - 影響戶數不是整數的案件不計入戶數，另記 unlisted；同一戶可能重複計入
上游回空清單＝目前沒有案件（寫 0）；讀不到或格式不對＝失敗，不寫 0。
"""
from __future__ import annotations

import re
from datetime import datetime
from typing import Optional

import requests

import config
from collectors.base import BaseCollector, TAIPEI_TZ

URL = "https://web.water.gov.tw/wateroffapi/openData/export/json"
REQUIRED = ("案件編號", "案件日期時間", "恢復日期時間", "影響戶數", "影響縣市")


def _time(text: object) -> Optional[datetime]:
    try:
        return datetime.strptime(str(text).strip(), "%Y-%m-%d %H:%M:%S").replace(tzinfo=TAIPEI_TZ)
    except ValueError:
        return None


def summarize(rows: list[dict], now: datetime) -> dict:
    """目前進行中案件的彙總；純函式。"""
    active = {}
    for r in rows:
        start, end = _time(r["案件日期時間"]), _time(r["恢復日期時間"])
        if start and end and start <= now < end:
            active[r["案件編號"]] = r
    by_county: dict[str, dict[str, int]] = {}
    households = unlisted = 0
    for r in active.values():
        text = str(r["影響戶數"] or "").strip()
        homes = int(text) if re.fullmatch(r"[0-9]+", text) else None
        households += homes or 0
        unlisted += homes is None
        names = [n.strip() for n in re.split(r"[,、]", str(r["影響縣市"] or ""))]
        names = sorted({n for n in names if n and n != "null"})
        for name in names:
            c = by_county.setdefault(name, {"cases": 0, "households": 0})
            c["cases"] += 1
            # 跨縣市案件上游只給總戶數，無法拆分，不計入任何一縣市的戶數
            if len(names) == 1:
                c["households"] += homes or 0
    return {
        "observed_hour": now.replace(minute=0, second=0, microsecond=0).isoformat(),
        "observed_at": now.isoformat(),
        "cases": len(active),
        "planned_cases": sum(r.get("案件類型") == "計畫性" for r in active.values()),
        "households": households,
        "unlisted_cases": unlisted,
        "by_county": by_county,
    }


class WaterOutageCollector(BaseCollector):
    name = "water_outage"
    interval_minutes = config.WATER_OUTAGE_INTERVAL

    def __init__(self):
        super().__init__()
        self._session = requests.Session()
        self._session.headers.update({"User-Agent": "GIS-DataCollectors/1.0", "Accept": "application/json"})

    def _fetch(self) -> list[dict]:
        # 上游偶爾很快就拒絕連線，重試一次
        for attempt in range(2):
            try:
                r = self._session.get(URL, timeout=30)
                r.raise_for_status()
                break
            except requests.RequestException:
                if attempt:
                    raise
        rows = r.json()
        if not isinstance(rows, list) or any(not isinstance(x, dict) or any(k not in x for k in REQUIRED) for x in rows):
            raise ValueError("台水停水公告格式異動")
        # 任一筆時間解析不出來，summarize 會悄悄略過它（進行中停水少算）；
        # 該小時列 DO NOTHING 之後也補不回，所以整批拒收、不寫部分結果
        if any(not (_time(x["案件日期時間"]) and _time(x["恢復日期時間"])) for x in rows):
            raise ValueError("台水停水公告時間格式異動")
        return rows

    def collect(self) -> dict:
        rows = self._fetch()
        summary = summarize(rows, datetime.now(TAIPEI_TZ))
        print(f"   ✓ 進行中 {summary['cases']} 件、{summary['households']} 戶（公告共 {len(rows)} 件）")
        return {"data": [summary], "raw_payload": rows, "count": len(rows)}

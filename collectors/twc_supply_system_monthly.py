"""台水主要供水系統每月供水戶數與供水量（data.gov.tw 152911）→ S3 原檔（不寫 Supabase）。

來源：https://www.water.gov.tw/opendata/syst8.csv（UTF-8 BOM；欄位 統計年(民國)、統計月、供水系統別、
供水戶數(戶)、供水量(立方公尺)；約 141 系統，只有最新一期，歷史靠我們逐月留）。授權代碼 1。
放哪（ADR-0026 §5.1）：月頻、整批替換的小表、前端不需伺服器端查詢 → 只存 S3 正本，不建表、不寫 migration。
  S3 key：twc_supply_system_monthly/periods/<西元年>-<月>.csv（原檔 bytes，sha256 放物件 metadata）
冪等：同期已存在且內容相同 → 略過；同期已存在但內容不同（上游回修）→ 另存
  periods/<年>-<月>.rev-<sha8>.csv，不覆寫舊檔。
排程：每日 1 次即可（來源每月才換一期，重複抓只 head 一次 S3）。
部署位置：本機 curl 可通；pulse-host（東京）是否被擋未驗證，先在容器內測連線，逾時再改走 HiCloud VM。
"""
from __future__ import annotations

import csv
import hashlib
import io
import re
from datetime import datetime

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

import config
from collectors.base import BaseCollector, TAIPEI_TZ

SOURCE_URL = "https://www.water.gov.tw/opendata/syst8.csv"
S3_PREFIX = "twc_supply_system_monthly/periods"
EXPECTED_COLUMNS = ["統計年", "統計月", "供水系統別", "供水戶數(戶)", "供水量(立方公尺)"]
MIN_SYSTEMS = 50  # 現況 141；遠低於此多半是改版或被截斷，視為失敗而不是「少了幾個系統」


def parse_syst8(content: bytes) -> list[dict]:
    """解析原檔；欄位改名、列數過少、數值壞掉一律 raise（不補 0、不丟列）。"""
    text = content.decode("utf-8-sig")
    reader = csv.DictReader(io.StringIO(text))
    header = [h.strip() for h in (reader.fieldnames or [])]
    if header != EXPECTED_COLUMNS:
        raise ValueError(f"syst8.csv 欄位與預期不符：{header}")
    rows = []
    for i, r in enumerate(reader, start=2):
        try:
            roc, month = int(r["統計年"].strip()), int(r["統計月"].strip())
        except (ValueError, AttributeError) as e:
            raise ValueError(f"syst8.csv 第 {i} 列年月無法解析：{r}") from e
        if not (1 <= month <= 12 and roc > 0):
            raise ValueError(f"syst8.csv 第 {i} 列年月超出範圍：{roc}/{month}")
        rows.append({
            "year": roc + 1911, "month": month, "system": (r["供水系統別"] or "").strip(),
            "households": _num(r["供水戶數(戶)"]), "supply_m3": _num(r["供水量(立方公尺)"]),
        })
    if len({r["system"] for r in rows}) < MIN_SYSTEMS:
        raise ValueError(f"syst8.csv 供水系統只有 {len({r['system'] for r in rows})} 個，低於 {MIN_SYSTEMS}")
    return rows


def _num(v) -> int | None:
    s = re.sub(r"[,\s\"]", "", v or "")
    if s in ("", "-"):
        return None  # 缺值保留 None，不當 0
    return int(float(s))


def period_of(rows: list[dict]) -> tuple[int, int]:
    return max((r["year"], r["month"]) for r in rows)


class TwcSupplySystemMonthlyCollector(BaseCollector):
    name = "twc_supply_system_monthly"
    interval_minutes = config.TWC_SUPPLY_SYSTEM_MONTHLY_INTERVAL
    heartbeat_without_writer = True

    def __init__(self):
        super().__init__()
        self._session = requests.Session()
        self._session.headers.update({"User-Agent": "GIS-DataCollectors/1.0 (twc-supply-system-monthly)"})
        retry = Retry(
            total=config.TWC_SUPPLY_SYSTEM_MONTHLY_HTTP_RETRIES,
            connect=config.TWC_SUPPLY_SYSTEM_MONTHLY_HTTP_RETRIES,
            read=config.TWC_SUPPLY_SYSTEM_MONTHLY_HTTP_RETRIES,
            backoff_factor=0.8,
            status_forcelist=(429, 500, 502, 503, 504),
            allowed_methods=frozenset(("GET",)),
            raise_on_status=False,  # 重試耗盡後由 raise_for_status 照舊回報失敗
        )
        self._session.mount("https://", HTTPAdapter(max_retries=retry))
        self._s3 = None

    def _s3_storage(self):
        if self._s3 is None:
            if not config.S3_BUCKET:
                raise RuntimeError("S3_BUCKET 未設定，twc_supply_system_monthly 沒有可寫的正本位置")
            from storage.s3 import S3Storage
            self._s3 = S3Storage()
        return self._s3

    def collect(self) -> dict:
        now = datetime.now(TAIPEI_TZ).replace(microsecond=0)
        resp = self._session.get(SOURCE_URL, timeout=config.REQUEST_TIMEOUT)
        resp.raise_for_status()
        content = resp.content
        rows = parse_syst8(content)
        year, month = period_of(rows)
        periods = sorted({(r["year"], r["month"]) for r in rows})
        sha = hashlib.sha256(content).hexdigest()
        base = f"{S3_PREFIX}/{year}-{month:02d}"

        s3 = self._s3_storage()
        key, action = f"{base}.csv", "stored"
        head = s3.head(key)
        if head is not None:
            if (head["Metadata"] or {}).get("sha256") == sha:
                action = "unchanged"
            else:
                key = f"{base}.rev-{sha[:8]}.csv"
                action = "unchanged" if s3.head(key) is not None else "revision"
        if action in ("stored", "revision"):
            s3.s3.put_object(Bucket=s3.bucket, Key=key, Body=content, ContentType="text/csv; charset=utf-8",
                             Metadata={"sha256": sha, "source-url": SOURCE_URL, "fetched-at": now.isoformat()})
        return {
            "action": action, "s3_key": key, "period": f"{year}-{month:02d}", "periods_in_file": len(periods),
            "system_count": len({r["system"] for r in rows}), "row_count": len(rows),
            "null_cells": sum(r["households"] is None or r["supply_m3"] is None for r in rows),
            "_source_date": f"{year}-{month:02d}-01", "_parse": True,
        }
